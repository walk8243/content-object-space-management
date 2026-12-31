use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::Config;
use crate::clamd::{ClamdError, ClamdScanner, StreamScanOutcome};
use crate::magic::verify_declared_and_magic_content_type;
use crate::protocol::{
    ERROR_CLAMD_SIZE_LIMIT_EXCEEDED, ERROR_CONTENT_TYPE_MISMATCH, ERROR_DELIVERY_ATTEMPTS_EXCEEDED,
    ERROR_FILE_SIZE_OUT_OF_RANGE, ERROR_QUARANTINE_MISSING_OR_DELETED,
    ERROR_VERIFIED_METADATA_MISMATCH, EVENT_TYPE_OBJECT_FINALIZE, GcsNotificationPayload,
    META_COSM_JOB_ID, META_COSM_SCAN_STATUS, ParsedOriginalObjectKey, SCAN_STATUS_CLEAN,
    ScanResultMessage,
};
use crate::pubsub::{PubSubClient, ReceivedPubSubMessage};
use crate::storage::{StorageClient, StorageError, StoredObjectMetadata};

pub const MAX_BACKOFF_MS: u64 = 30_000;
const INITIAL_BACKOFF_MS: u64 = 1_000;
const MAX_PULL_MESSAGES: u32 = 1;
pub const DEFAULT_NACK_DELAY_MS: u64 = 250;
const MAX_SHUTDOWN_NACK_TIMEOUT_SECS: u64 = 5;
const HEARTBEAT_SHUTDOWN_WAIT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLeaseSettings {
    pub lease_extension_secs: u32,
    pub renew_interval: Duration,
    pub modify_deadline_timeout: Duration,
    pub max_lease_duration: Duration,
    pub shutdown_grace: Duration,
    pub max_delivery_attempts_fallback: u32,
    pub nack_delay: Duration,
}

impl Default for WorkerLeaseSettings {
    fn default() -> Self {
        Self {
            lease_extension_secs: crate::DEFAULT_LEASE_EXTENSION_SECS as u32,
            renew_interval: Duration::from_secs(crate::DEFAULT_LEASE_RENEW_INTERVAL_SECS),
            modify_deadline_timeout: Duration::from_secs(
                crate::DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS,
            ),
            max_lease_duration: Duration::from_secs(crate::DEFAULT_MAX_LEASE_DURATION_SECS),
            shutdown_grace: Duration::from_secs(crate::DEFAULT_SHUTDOWN_GRACE_SECS),
            max_delivery_attempts_fallback: crate::DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK,
            nack_delay: Duration::from_millis(DEFAULT_NACK_DELAY_MS),
        }
    }
}

impl WorkerLeaseSettings {
    pub fn from_config(config: &Config) -> Self {
        Self {
            lease_extension_secs: u32::try_from(config.lease_extension_secs)
                .unwrap_or(crate::MAX_LEASE_EXTENSION_SECS as u32),
            renew_interval: Duration::from_secs(config.lease_renew_interval_secs),
            modify_deadline_timeout: Duration::from_secs(config.modify_deadline_timeout_secs),
            max_lease_duration: Duration::from_secs(config.max_lease_duration_secs),
            shutdown_grace: Duration::from_secs(config.shutdown_grace_secs),
            max_delivery_attempts_fallback: config.max_delivery_attempts_fallback,
            nack_delay: Duration::from_millis(DEFAULT_NACK_DELAY_MS),
        }
    }

    fn shutdown_nack_timeout(&self) -> Duration {
        self.modify_deadline_timeout
            .min(Duration::from_secs(MAX_SHUTDOWN_NACK_TIMEOUT_SECS))
    }

    /// Strict inequality ensures normal Pub/Sub DLQ forwarding (`maxDeliveryAttempts=5`)
    /// is never pre-empted by the local fallback safety valve (default `10`).
    fn should_trigger_fallback(&self, delivery_attempt: Option<u32>) -> bool {
        self.max_delivery_attempts_fallback > 0
            && delivery_attempt.is_some_and(|attempt| attempt > self.max_delivery_attempts_fallback)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageDisposition {
    Acked,
    Nacked,
    SkippedInFlight,
}

enum ScanExecutionOutcome {
    TerminalPublished,
    TransientFailure { reason: String },
}

enum SupervisedOutcome {
    Finished {
        outcome: ScanExecutionOutcome,
        shutting_down: bool,
    },
    MaxLeaseExceeded {
        shutting_down: bool,
    },
    ShutdownGraceExceeded,
}

struct ActiveJobGuard {
    active_jobs: Arc<Mutex<HashSet<String>>>,
    key: String,
}

impl ActiveJobGuard {
    fn try_acquire(active_jobs: &Arc<Mutex<HashSet<String>>>, key: String) -> Option<Self> {
        let mut guard = active_jobs.lock().unwrap_or_else(|err| err.into_inner());
        if !guard.insert(key.clone()) {
            return None;
        }
        Some(Self {
            active_jobs: Arc::clone(active_jobs),
            key,
        })
    }
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        let mut guard = self
            .active_jobs
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        guard.remove(&self.key);
    }
}

struct LeaseHeartbeat {
    stop_tx: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

impl LeaseHeartbeat {
    fn spawn<P>(
        pubsub: Arc<P>,
        subscription: String,
        ack_id: String,
        job_id: String,
        lease_extension_secs: u32,
        renew_interval: Duration,
        modify_deadline_timeout: Duration,
    ) -> Self
    where
        P: PubSubClient + 'static,
    {
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            let ack_ids = [ack_id];
            loop {
                if wait_or_shutdown(renew_interval, &mut stop_rx).await {
                    break;
                }
                if *stop_rx.borrow() {
                    break;
                }
                if let Err(err) = pubsub
                    .modify_ack_deadline(
                        &subscription,
                        &ack_ids,
                        lease_extension_secs,
                        modify_deadline_timeout,
                    )
                    .await
                {
                    if !*stop_rx.borrow() {
                        tracing::warn!(
                            job_id = %job_id,
                            subscription = %subscription,
                            lease_extension_secs,
                            error = %err,
                            "failed to extend Cloud Pub/Sub lease"
                        );
                    }
                } else {
                    tracing::debug!(
                        job_id = %job_id,
                        subscription = %subscription,
                        lease_extension_secs,
                        "extended Cloud Pub/Sub lease"
                    );
                }
            }
        });
        Self { stop_tx, handle }
    }

    async fn stop(self) {
        let _ = self.stop_tx.send(true);
        if let Err(err) = self.handle.await {
            tracing::warn!(error = %err, "lease heartbeat task join failed");
        }
    }

    async fn stop_for_shutdown(mut self, modify_deadline_timeout: Duration) {
        let _ = self.stop_tx.send(true);
        let wait_limit = HEARTBEAT_SHUTDOWN_WAIT.min(modify_deadline_timeout);
        if tokio::time::timeout(wait_limit, &mut self.handle)
            .await
            .is_err()
        {
            self.handle.abort();
            let _ = self.handle.await;
        }
    }
}

pub struct VirusScanWorker<S, P, C> {
    storage: S,
    pubsub: Arc<P>,
    scanner: C,
    active_jobs: Arc<Mutex<HashSet<String>>>,
    quarantine_bucket: String,
    verified_bucket: String,
    events_subscription: String,
    results_topic: String,
    max_scan_size_bytes: u64,
    poll_interval: Duration,
    lease: WorkerLeaseSettings,
}

impl<S, P, C> VirusScanWorker<S, P, C>
where
    S: StorageClient,
    P: PubSubClient + 'static,
    C: ClamdScanner,
{
    pub fn from_config(config: &Config, storage: S, pubsub: P, scanner: C) -> Self {
        Self {
            storage,
            pubsub: Arc::new(pubsub),
            scanner,
            active_jobs: Arc::new(Mutex::new(HashSet::new())),
            quarantine_bucket: config.quarantine_bucket.clone(),
            verified_bucket: config.verified_bucket.clone(),
            events_subscription: config.quarantine_events_subscription.clone(),
            results_topic: config.scan_results_topic.clone(),
            max_scan_size_bytes: config.max_scan_size_bytes,
            poll_interval: Duration::from_millis(config.poll_interval_ms),
            lease: WorkerLeaseSettings::from_config(config),
        }
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        let mut consecutive_failures: u32 = 0;
        tracing::info!(
            subscription = %self.events_subscription,
            results_topic = %self.results_topic,
            quarantine_bucket = %self.quarantine_bucket,
            verified_bucket = %self.verified_bucket,
            max_scan_size_bytes = self.max_scan_size_bytes,
            lease_extension_secs = self.lease.lease_extension_secs,
            renew_interval_ms = self.lease.renew_interval.as_millis() as u64,
            max_lease_duration_secs = self.lease.max_lease_duration.as_secs(),
            shutdown_grace_secs = self.lease.shutdown_grace.as_secs(),
            max_delivery_attempts_fallback = self.lease.max_delivery_attempts_fallback,
            "virus scan worker loop started"
        );

        loop {
            if *shutdown.borrow() {
                break;
            }

            let pull_result = tokio::select! {
                res = self.pubsub.pull(&self.events_subscription, MAX_PULL_MESSAGES) => res,
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
            };

            let messages = match pull_result {
                Ok(messages) => {
                    if consecutive_failures > 0 {
                        tracing::info!(
                            subscription = %self.events_subscription,
                            "recovered Cloud Pub/Sub connection"
                        );
                        consecutive_failures = 0;
                    }
                    messages
                }
                Err(err) => {
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    let backoff = compute_backoff_duration(consecutive_failures);
                    if consecutive_failures == 1 {
                        tracing::warn!(
                            subscription = %self.events_subscription,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %err,
                            "failed to pull quarantine events; backing off"
                        );
                    } else {
                        tracing::debug!(
                            subscription = %self.events_subscription,
                            consecutive_failures,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %err,
                            "still unable to pull quarantine events"
                        );
                    }
                    if wait_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    continue;
                }
            };

            if messages.is_empty() {
                if wait_or_shutdown(self.poll_interval, &mut shutdown).await {
                    break;
                }
                continue;
            }

            let mut iter = messages.into_iter();
            while let Some(message) = iter.next() {
                if *shutdown.borrow() {
                    let timeout = self.lease.shutdown_nack_timeout();
                    let _ = self.nack_one(&message.ack_id, timeout).await;
                    for remaining in iter {
                        let _ = self.nack_one(&remaining.ack_id, timeout).await;
                    }
                    tracing::info!("virus scan worker loop stopped");
                    return;
                }
                let _ = self.handle_message(message, &mut shutdown).await;
            }
        }

        tracing::info!("virus scan worker loop stopped");
    }

    pub async fn poll_once(&self) -> Result<usize, String> {
        let (_tx, mut shutdown) = watch::channel(false);
        let messages = self
            .pubsub
            .pull(&self.events_subscription, MAX_PULL_MESSAGES)
            .await
            .map_err(|err| err.to_string())?;
        let mut acked = 0;
        for message in messages {
            if self.handle_message(message, &mut shutdown).await == MessageDisposition::Acked {
                acked += 1;
            }
        }
        Ok(acked)
    }

    async fn handle_message(
        &self,
        message: ReceivedPubSubMessage,
        shutdown: &mut watch::Receiver<bool>,
    ) -> MessageDisposition {
        let ReceivedPubSubMessage {
            ack_id,
            message_id,
            delivery_attempt,
            attributes,
            data,
        } = message;

        // Ignore non-OBJECT_FINALIZE notifications silently when eventType attribute is present.
        if let Some(event_type) = attributes.get("eventType")
            && event_type != EVENT_TYPE_OBJECT_FINALIZE
        {
            tracing::debug!(
                message_id = %message_id,
                event_type = %event_type,
                "ignoring non-OBJECT_FINALIZE quarantine notification"
            );
            return if self.ack_one(&ack_id).await {
                MessageDisposition::Acked
            } else {
                MessageDisposition::Nacked
            };
        }

        let raw_json = match data {
            Ok(raw) => raw,
            Err(reason) => {
                return self
                    .handle_poison_message(
                        &ack_id,
                        &message_id,
                        delivery_attempt,
                        &attributes,
                        &reason,
                        shutdown,
                    )
                    .await;
            }
        };

        let payload: GcsNotificationPayload = match serde_json::from_str(&raw_json) {
            Ok(payload) => payload,
            Err(err) => {
                return self
                    .handle_poison_message(
                        &ack_id,
                        &message_id,
                        delivery_attempt,
                        &attributes,
                        &format!("unparseable GCS notification JSON: {err}"),
                        shutdown,
                    )
                    .await;
            }
        };

        if payload.bucket.trim().is_empty() || payload.name.trim().is_empty() {
            return self
                .handle_poison_message(
                    &ack_id,
                    &message_id,
                    delivery_attempt,
                    &attributes,
                    "missing required bucket or name in GCS notification",
                    shutdown,
                )
                .await;
        }

        if payload.bucket != self.quarantine_bucket {
            tracing::error!(
                message_id = %message_id,
                expected_bucket = %self.quarantine_bucket,
                actual_bucket = %payload.bucket,
                object_key = %payload.name,
                "received notification for unexpected bucket; skipping and acknowledging"
            );
            return if self.ack_one(&ack_id).await {
                MessageDisposition::Acked
            } else {
                MessageDisposition::Nacked
            };
        }

        let parsed_key = match ParsedOriginalObjectKey::parse(&payload.name) {
            Ok(parsed) => parsed,
            Err(reason) => {
                if let Err(del_err) = self
                    .storage
                    .delete_object(&self.quarantine_bucket, &payload.name)
                    .await
                {
                    tracing::warn!(
                        message_id = %message_id,
                        object_key = %payload.name,
                        error = %del_err,
                        "best-effort delete failed for invalid object key in quarantine bucket"
                    );
                }
                tracing::error!(
                    message_id = %message_id,
                    bucket = %payload.bucket,
                    object_key = %payload.name,
                    reason = %reason,
                    "invalid object key in quarantine bucket; acknowledging without notifying ingestion-api"
                );
                return if self.ack_one(&ack_id).await {
                    MessageDisposition::Acked
                } else {
                    MessageDisposition::Nacked
                };
            }
        };

        // Layer 1 idempotency: avoid duplicate in-process work without premature Ack or Nack spin.
        let Some(_active_guard) =
            ActiveJobGuard::try_acquire(&self.active_jobs, parsed_key.object_key.clone())
        else {
            tracing::warn!(
                job_id = %parsed_key.job_id,
                object_key = %parsed_key.object_key,
                message_id = %message_id,
                "scan already running in this worker process; skipping duplicate without ack or immediate nack"
            );
            return MessageDisposition::SkippedInFlight;
        };

        let heartbeat = LeaseHeartbeat::spawn(
            Arc::clone(&self.pubsub),
            self.events_subscription.clone(),
            ack_id.clone(),
            parsed_key.job_id.clone(),
            self.lease.lease_extension_secs,
            self.lease.renew_interval,
            self.lease.modify_deadline_timeout,
        );

        let supervised = {
            let max_lease_deadline = Instant::now() + self.lease.max_lease_duration;
            let scan_fut = self.execute_scan(&payload, &parsed_key);
            tokio::pin!(scan_fut);

            if *shutdown.borrow() {
                let grace_deadline =
                    (Instant::now() + self.lease.shutdown_grace).min(max_lease_deadline);
                tokio::select! {
                    outcome = &mut scan_fut => SupervisedOutcome::Finished {
                        outcome,
                        shutting_down: true,
                    },
                    () = tokio::time::sleep_until(grace_deadline) => {
                        if max_lease_deadline <= grace_deadline {
                            SupervisedOutcome::MaxLeaseExceeded { shutting_down: true }
                        } else {
                            SupervisedOutcome::ShutdownGraceExceeded
                        }
                    }
                }
            } else {
                tokio::select! {
                    outcome = &mut scan_fut => SupervisedOutcome::Finished {
                        outcome,
                        shutting_down: *shutdown.borrow(),
                    },
                    () = tokio::time::sleep_until(max_lease_deadline) => {
                        SupervisedOutcome::MaxLeaseExceeded {
                            shutting_down: *shutdown.borrow(),
                        }
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            let grace_deadline =
                                (Instant::now() + self.lease.shutdown_grace).min(max_lease_deadline);
                            tracing::info!(
                                job_id = %parsed_key.job_id,
                                grace_secs = self.lease.shutdown_grace.as_secs(),
                                "shutdown requested during scan; waiting within grace period while keeping lease alive"
                            );
                            tokio::select! {
                                outcome = &mut scan_fut => SupervisedOutcome::Finished {
                                    outcome,
                                    shutting_down: true,
                                },
                                () = tokio::time::sleep_until(grace_deadline) => {
                                    if max_lease_deadline <= grace_deadline {
                                        SupervisedOutcome::MaxLeaseExceeded { shutting_down: true }
                                    } else {
                                        SupervisedOutcome::ShutdownGraceExceeded
                                    }
                                }
                            }
                        } else {
                            tokio::select! {
                                outcome = &mut scan_fut => SupervisedOutcome::Finished {
                                    outcome,
                                    shutting_down: false,
                                },
                                () = tokio::time::sleep_until(max_lease_deadline) => {
                                    SupervisedOutcome::MaxLeaseExceeded { shutting_down: false }
                                }
                            }
                        }
                    }
                }
            }
        };

        match supervised {
            SupervisedOutcome::Finished {
                outcome: ScanExecutionOutcome::TerminalPublished,
                shutting_down,
            } => {
                if shutting_down {
                    heartbeat
                        .stop_for_shutdown(self.lease.modify_deadline_timeout)
                        .await;
                } else {
                    heartbeat.stop().await;
                }
                if self.ack_one(&ack_id).await {
                    MessageDisposition::Acked
                } else {
                    MessageDisposition::Nacked
                }
            }
            SupervisedOutcome::Finished {
                outcome: ScanExecutionOutcome::TransientFailure { reason },
                shutting_down,
            } => {
                self.finish_transient_failure(
                    heartbeat,
                    &payload,
                    &parsed_key,
                    &ack_id,
                    delivery_attempt,
                    reason,
                    shutting_down,
                    shutdown,
                )
                .await
            }
            SupervisedOutcome::MaxLeaseExceeded { shutting_down } => {
                let reason = format!(
                    "scan exceeded max lease duration of {}s",
                    self.lease.max_lease_duration.as_secs()
                );
                tracing::error!(job_id = %parsed_key.job_id, %reason, "aborting stuck virus scan");
                self.finish_transient_failure(
                    heartbeat,
                    &payload,
                    &parsed_key,
                    &ack_id,
                    delivery_attempt,
                    reason,
                    shutting_down,
                    shutdown,
                )
                .await
            }
            SupervisedOutcome::ShutdownGraceExceeded => {
                tracing::warn!(
                    job_id = %parsed_key.job_id,
                    grace_secs = self.lease.shutdown_grace.as_secs(),
                    "shutdown grace period exceeded; stopping heartbeat and sending short-timeout Nack"
                );
                heartbeat
                    .stop_for_shutdown(self.lease.modify_deadline_timeout)
                    .await;
                let _ = self
                    .nack_one(&ack_id, self.lease.shutdown_nack_timeout())
                    .await;
                MessageDisposition::Nacked
            }
        }
    }

    async fn execute_scan(
        &self,
        payload: &GcsNotificationPayload,
        key: &ParsedOriginalObjectKey,
    ) -> ScanExecutionOutcome {
        // 4-pattern DB-independent crash-recovery truth table (ADR 0003 §3.4).
        let q_meta = match self
            .storage
            .get_object_metadata(&self.quarantine_bucket, &key.object_key)
            .await
        {
            Ok(meta) => meta,
            Err(err) => {
                tracing::error!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    error = %err,
                    "storage error reading quarantine metadata; preserving quarantine for retry"
                );
                return ScanExecutionOutcome::TransientFailure {
                    reason: err.to_string(),
                };
            }
        };

        let v_meta = match self
            .storage
            .get_object_metadata(&self.verified_bucket, &key.object_key)
            .await
        {
            Ok(meta) => meta,
            Err(err) => {
                tracing::error!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    error = %err,
                    "storage error reading verified metadata; preserving quarantine for retry"
                );
                return ScanExecutionOutcome::TransientFailure {
                    reason: err.to_string(),
                };
            }
        };

        let q_meta = match (q_meta, v_meta) {
            (Some(q), Some(v)) => {
                if is_verified_clean_for_job(&v, &key.job_id) {
                    if let Err(err) = self
                        .storage
                        .delete_object(&self.quarantine_bucket, &key.object_key)
                        .await
                    {
                        tracing::error!(
                            job_id = %key.job_id,
                            error = %err,
                            "failed to delete already-promoted quarantine object; will retry"
                        );
                        return ScanExecutionOutcome::TransientFailure {
                            reason: format!("failed to delete quarantine object: {err}"),
                        };
                    }
                    let result = ScanResultMessage::clean(
                        key,
                        &self.verified_bucket,
                        v.content_type
                            .or(q.content_type)
                            .or_else(|| payload.content_type.clone()),
                        v.size_bytes.or(q.size_bytes).or(payload.size),
                    );
                    tracing::info!(
                        job_id = %key.job_id,
                        object_key = %key.object_key,
                        "recovered 200/200 state: skipped rescan, deleted quarantine, republishing clean"
                    );
                    return self.publish_result(&result).await;
                }
                tracing::info!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    "verified object metadata mismatch on 200/200 state; running normal scan to overwrite"
                );
                q
            }
            (None, Some(v)) => {
                return self.recover_from_verified_only(payload, key, &v).await;
            }
            (None, None) => {
                let result = ScanResultMessage::failed(
                    key,
                    &self.quarantine_bucket,
                    payload.content_type.clone(),
                    payload.size,
                    ERROR_QUARANTINE_MISSING_OR_DELETED,
                    "object is missing from both quarantine and verified buckets",
                );
                tracing::warn!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    "recovered 404/404 state: publishing failed result"
                );
                return self.publish_result(&result).await;
            }
            (Some(q), None) => q,
        };

        let declared_content_type = q_meta
            .content_type
            .clone()
            .or_else(|| payload.content_type.clone());
        let declared_size = q_meta.size_bytes.or(payload.size);

        if let Some(size) = declared_size
            && (size == 0 || size > self.max_scan_size_bytes)
        {
            let msg = format!(
                "file size {size} bytes is outside allowed range 1..={}",
                self.max_scan_size_bytes
            );
            tracing::warn!(job_id = %key.job_id, object_key = %key.object_key, size, %msg, "rejecting out-of-range quarantine object before streaming");
            return self
                .reject_permanent_and_delete(
                    key,
                    declared_content_type,
                    Some(size),
                    ERROR_FILE_SIZE_OUT_OF_RANGE,
                    msg,
                )
                .await;
        }

        let stream = match self
            .storage
            .open_object_stream(&self.quarantine_bucket, &key.object_key)
            .await
        {
            Ok(stream) => stream,
            Err(StorageError::NotFound(_)) => {
                return match self
                    .storage
                    .get_object_metadata(&self.verified_bucket, &key.object_key)
                    .await
                {
                    Ok(Some(v)) => self.recover_from_verified_only(payload, key, &v).await,
                    Ok(None) => {
                        let result = ScanResultMessage::failed(
                            key,
                            &self.quarantine_bucket,
                            declared_content_type,
                            declared_size,
                            ERROR_QUARANTINE_MISSING_OR_DELETED,
                            "quarantine object disappeared before scan stream opened",
                        );
                        self.publish_result(&result).await
                    }
                    Err(err) => ScanExecutionOutcome::TransientFailure {
                        reason: err.to_string(),
                    },
                };
            }
            Err(err) => {
                tracing::error!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    error = %err,
                    "storage error opening quarantine stream; preserving quarantine for retry"
                );
                return ScanExecutionOutcome::TransientFailure {
                    reason: err.to_string(),
                };
            }
        };

        let scan_outcome = match self
            .scanner
            .scan_stream(stream, self.max_scan_size_bytes)
            .await
        {
            Ok(outcome) => outcome,
            Err(ClamdError::Transient(reason)) | Err(ClamdError::PermanentStream(reason)) => {
                tracing::error!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    error = %reason,
                    "clamd or stream read failure; keeping quarantine object for retry"
                );
                return ScanExecutionOutcome::TransientFailure { reason };
            }
        };

        match scan_outcome {
            // Priority 1: clamd FOUND always emits `infected` regardless of magic-byte mismatch.
            StreamScanOutcome::Infected {
                signature,
                size_bytes,
                ..
            } => {
                if let Err(err) = self
                    .storage
                    .delete_object(&self.quarantine_bucket, &key.object_key)
                    .await
                {
                    tracing::error!(
                        job_id = %key.job_id,
                        signature = %signature,
                        error = %err,
                        "failed to delete infected object from quarantine; will retry"
                    );
                    return ScanExecutionOutcome::TransientFailure {
                        reason: format!("failed to delete infected quarantine object: {err}"),
                    };
                }
                let result = ScanResultMessage::infected(
                    key,
                    &self.quarantine_bucket,
                    declared_content_type,
                    Some(size_bytes),
                    signature.clone(),
                );
                tracing::warn!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    signature = %signature,
                    size_bytes,
                    "malware detected; deleted from quarantine and publishing infected result"
                );
                self.publish_result(&result).await
            }
            // Priority 2a: stream size out of allowed bounds.
            StreamScanOutcome::SizeOutOfRange { observed_bytes } => {
                let msg = format!(
                    "streamed file size {observed_bytes} bytes is outside allowed range 1..={}",
                    self.max_scan_size_bytes
                );
                tracing::warn!(job_id = %key.job_id, object_key = %key.object_key, observed_bytes, %msg, "rejecting out-of-range streamed object");
                self.reject_permanent_and_delete(
                    key,
                    declared_content_type,
                    Some(observed_bytes),
                    ERROR_FILE_SIZE_OUT_OF_RANGE,
                    msg,
                )
                .await
            }
            // Priority 2b: clamd StreamMaxLength exceeded.
            StreamScanOutcome::ClamdSizeLimitExceeded { raw_response } => {
                tracing::warn!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    raw_response = %raw_response,
                    "clamd reported INSTREAM size limit exceeded"
                );
                self.reject_permanent_and_delete(
                    key,
                    declared_content_type,
                    declared_size,
                    ERROR_CLAMD_SIZE_LIMIT_EXCEEDED,
                    raw_response,
                )
                .await
            }
            // Priority 2c / Priority 3: verify declared Content-Type against in-flight magic bytes.
            StreamScanOutcome::Clean {
                size_bytes,
                header_bytes,
            } => {
                let canonical_mime = match verify_declared_and_magic_content_type(
                    declared_content_type.as_deref(),
                    &header_bytes,
                ) {
                    Ok(mime) => mime,
                    Err(mismatch_reason) => {
                        tracing::warn!(
                            job_id = %key.job_id,
                            object_key = %key.object_key,
                            declared = ?declared_content_type,
                            reason = %mismatch_reason,
                            "clamd reported OK but Content-Type mismatched magic bytes"
                        );
                        return self
                            .reject_permanent_and_delete(
                                key,
                                declared_content_type,
                                Some(size_bytes),
                                ERROR_CONTENT_TYPE_MISMATCH,
                                mismatch_reason,
                            )
                            .await;
                    }
                };

                let mut custom_metadata = BTreeMap::new();
                custom_metadata.insert(META_COSM_JOB_ID.to_owned(), key.job_id.clone());
                custom_metadata.insert(
                    META_COSM_SCAN_STATUS.to_owned(),
                    SCAN_STATUS_CLEAN.to_owned(),
                );

                if let Err(err) = self
                    .storage
                    .rewrite_object(
                        &self.quarantine_bucket,
                        &key.object_key,
                        &self.verified_bucket,
                        &key.object_key,
                        canonical_mime,
                        &custom_metadata,
                    )
                    .await
                {
                    // Never delete a clean quarantine object on auth/IAM/API errors (ADR 0003 §3.4).
                    tracing::error!(
                        job_id = %key.job_id,
                        object_key = %key.object_key,
                        error = %err,
                        "failed to rewrite clean object to verified bucket; keeping quarantine for retry"
                    );
                    return ScanExecutionOutcome::TransientFailure {
                        reason: format!("failed to rewrite object to verified bucket: {err}"),
                    };
                }

                if let Err(err) = self
                    .storage
                    .delete_object(&self.quarantine_bucket, &key.object_key)
                    .await
                {
                    tracing::error!(
                        job_id = %key.job_id,
                        object_key = %key.object_key,
                        error = %err,
                        "failed to delete promoted object from quarantine; will retry via 200/200 recovery"
                    );
                    return ScanExecutionOutcome::TransientFailure {
                        reason: format!("failed to delete promoted quarantine object: {err}"),
                    };
                }

                let result = ScanResultMessage::clean(
                    key,
                    &self.verified_bucket,
                    Some(canonical_mime.to_owned()),
                    Some(size_bytes),
                );
                tracing::info!(
                    job_id = %key.job_id,
                    object_key = %key.object_key,
                    content_type = canonical_mime,
                    size_bytes,
                    "clean object promoted to verified bucket and deleted from quarantine"
                );
                self.publish_result(&result).await
            }
        }
    }

    async fn recover_from_verified_only(
        &self,
        payload: &GcsNotificationPayload,
        key: &ParsedOriginalObjectKey,
        verified_meta: &StoredObjectMetadata,
    ) -> ScanExecutionOutcome {
        if is_verified_clean_for_job(verified_meta, &key.job_id) {
            let result = ScanResultMessage::clean(
                key,
                &self.verified_bucket,
                verified_meta
                    .content_type
                    .clone()
                    .or_else(|| payload.content_type.clone()),
                verified_meta.size_bytes.or(payload.size),
            );
            tracing::info!(
                job_id = %key.job_id,
                object_key = %key.object_key,
                "recovered 404/200 state: reconstructed clean result from verified metadata"
            );
            self.publish_result(&result).await
        } else {
            let result = ScanResultMessage::failed(
                key,
                &self.quarantine_bucket,
                verified_meta
                    .content_type
                    .clone()
                    .or_else(|| payload.content_type.clone()),
                verified_meta.size_bytes.or(payload.size),
                ERROR_VERIFIED_METADATA_MISMATCH,
                "verified object exists but cosmJobId/cosmScanStatus metadata does not match",
            );
            tracing::warn!(
                job_id = %key.job_id,
                object_key = %key.object_key,
                "recovered 404/200 state with metadata mismatch: publishing failed result"
            );
            self.publish_result(&result).await
        }
    }

    async fn reject_permanent_and_delete(
        &self,
        key: &ParsedOriginalObjectKey,
        content_type: Option<String>,
        size_bytes: Option<u64>,
        error_code: &str,
        error_message: String,
    ) -> ScanExecutionOutcome {
        if let Err(err) = self
            .storage
            .delete_object(&self.quarantine_bucket, &key.object_key)
            .await
        {
            tracing::error!(
                job_id = %key.job_id,
                object_key = %key.object_key,
                error_code,
                error = %err,
                "failed to delete rejected object from quarantine; will retry"
            );
            return ScanExecutionOutcome::TransientFailure {
                reason: format!("failed to delete rejected quarantine object: {err}"),
            };
        }
        let result = ScanResultMessage::failed(
            key,
            &self.quarantine_bucket,
            content_type,
            size_bytes,
            error_code,
            error_message,
        );
        self.publish_result(&result).await
    }

    async fn publish_result(&self, result: &ScanResultMessage) -> ScanExecutionOutcome {
        if let Err(err) = self.pubsub.publish_json(&self.results_topic, result).await {
            tracing::error!(
                job_id = %result.job_id,
                status = %result.status,
                error = %err,
                "failed to publish scan result"
            );
            return ScanExecutionOutcome::TransientFailure {
                reason: format!("failed to publish scan result: {err}"),
            };
        }
        ScanExecutionOutcome::TerminalPublished
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_transient_failure(
        &self,
        heartbeat: LeaseHeartbeat,
        payload: &GcsNotificationPayload,
        key: &ParsedOriginalObjectKey,
        ack_id: &str,
        delivery_attempt: Option<u32>,
        reason: String,
        shutting_down: bool,
        shutdown: &mut watch::Receiver<bool>,
    ) -> MessageDisposition {
        if !shutting_down && self.lease.should_trigger_fallback(delivery_attempt) {
            let fallback_reason = format!(
                "Worker fallback after deliveryAttempt={}: {reason}",
                delivery_attempt.unwrap_or_default()
            );
            let failed_event = ScanResultMessage::failed(
                key,
                &self.quarantine_bucket,
                payload.content_type.clone(),
                payload.size,
                ERROR_DELIVERY_ATTEMPTS_EXCEEDED,
                fallback_reason,
            );
            match self
                .pubsub
                .publish_json(&self.results_topic, &failed_event)
                .await
            {
                Ok(()) => {
                    tracing::error!(
                        job_id = %key.job_id,
                        delivery_attempt = ?delivery_attempt,
                        fallback_limit = self.lease.max_delivery_attempts_fallback,
                        reason = %reason,
                        "deliveryAttempt exceeded local fallback limit; published failed event and acknowledging"
                    );
                    heartbeat.stop().await;
                    let _ = self.ack_one(ack_id).await;
                    return MessageDisposition::Acked;
                }
                Err(err) => {
                    tracing::error!(
                        job_id = %key.job_id,
                        delivery_attempt = ?delivery_attempt,
                        error = %err,
                        "deliveryAttempt exceeded local fallback limit but failed event publish failed; Nacking instead"
                    );
                }
            }
        }

        if shutting_down {
            heartbeat
                .stop_for_shutdown(self.lease.modify_deadline_timeout)
                .await;
            let _ = self
                .nack_one(ack_id, self.lease.shutdown_nack_timeout())
                .await;
            return MessageDisposition::Nacked;
        }

        heartbeat.stop().await;
        let cancelled = if !self.lease.nack_delay.is_zero() {
            wait_or_shutdown(self.lease.nack_delay, shutdown).await
        } else {
            false
        };
        let nack_timeout = if cancelled {
            self.lease.shutdown_nack_timeout()
        } else {
            self.lease.modify_deadline_timeout
        };
        let _ = self.nack_one(ack_id, nack_timeout).await;
        MessageDisposition::Nacked
    }

    async fn handle_poison_message(
        &self,
        ack_id: &str,
        message_id: &str,
        delivery_attempt: Option<u32>,
        attributes: &std::collections::HashMap<String, String>,
        reason: &str,
        shutdown: &mut watch::Receiver<bool>,
    ) -> MessageDisposition {
        if self.lease.should_trigger_fallback(delivery_attempt) {
            tracing::error!(
                message_id = %message_id,
                delivery_attempt = ?delivery_attempt,
                fallback_limit = self.lease.max_delivery_attempts_fallback,
                ?attributes,
                reason = %reason,
                "poison quarantine notification exceeded local fallback limit; acknowledging after logging"
            );
            let _ = self.ack_one(ack_id).await;
            return MessageDisposition::Acked;
        }

        tracing::warn!(
            message_id = %message_id,
            delivery_attempt = ?delivery_attempt,
            ?attributes,
            reason = %reason,
            "poison quarantine notification received; Nacking toward DLQ"
        );
        let cancelled = if !*shutdown.borrow() && !self.lease.nack_delay.is_zero() {
            wait_or_shutdown(self.lease.nack_delay, shutdown).await
        } else {
            *shutdown.borrow()
        };
        let nack_timeout = if cancelled {
            self.lease.shutdown_nack_timeout()
        } else {
            self.lease.modify_deadline_timeout
        };
        let _ = self.nack_one(ack_id, nack_timeout).await;
        MessageDisposition::Nacked
    }

    async fn ack_one(&self, ack_id: &str) -> bool {
        let ids = [ack_id.to_owned()];
        if let Err(err) = self
            .pubsub
            .acknowledge(&self.events_subscription, &ids)
            .await
        {
            tracing::warn!(error = %err, "failed to acknowledge quarantine event message");
            return false;
        }
        true
    }

    async fn nack_one(&self, ack_id: &str, timeout: Duration) -> bool {
        let ids = [ack_id.to_owned()];
        if let Err(err) = self
            .pubsub
            .modify_ack_deadline(&self.events_subscription, &ids, 0, timeout)
            .await
        {
            tracing::warn!(error = %err, "failed to explicitly Nack quarantine event message");
            return false;
        }
        true
    }
}

fn is_verified_clean_for_job(meta: &StoredObjectMetadata, expected_job_id: &str) -> bool {
    meta.custom_metadata
        .get(META_COSM_JOB_ID)
        .map(String::as_str)
        == Some(expected_job_id)
        && meta
            .custom_metadata
            .get(META_COSM_SCAN_STATUS)
            .map(String::as_str)
            == Some(SCAN_STATUS_CLEAN)
}

pub fn compute_backoff_duration(consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(5);
    let ms = INITIAL_BACKOFF_MS
        .saturating_mul(1u64 << shift)
        .min(MAX_BACKOFF_MS);
    Duration::from_millis(ms)
}

async fn wait_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        () = tokio::time::sleep(duration) => *shutdown.borrow(),
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap, VecDeque};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::sync::{Notify, watch};

    use super::{MessageDisposition, VirusScanWorker, WorkerLeaseSettings};
    use crate::Config;
    use crate::clamd::{ClamdError, ClamdScanner, StreamScanOutcome};
    use crate::protocol::{
        ERROR_CONTENT_TYPE_MISMATCH, ERROR_DELIVERY_ATTEMPTS_EXCEEDED,
        ERROR_FILE_SIZE_OUT_OF_RANGE, ERROR_QUARANTINE_MISSING_OR_DELETED,
        ERROR_VERIFIED_METADATA_MISMATCH, ERROR_VIRUS_DETECTED, EVENT_TYPE_OBJECT_FINALIZE,
        META_COSM_JOB_ID, META_COSM_SCAN_STATUS, SCAN_STATUS_CLEAN, SCAN_STATUS_FAILED,
        SCAN_STATUS_INFECTED, ScanResultMessage,
    };
    use crate::pubsub::{PubSubClient, PubSubError, ReceivedPubSubMessage};
    use crate::storage::{
        ObjectChunkStream, StorageClient, StorageError, StoredObjectMetadata, VecChunkStream,
    };

    const QUARANTINE_BUCKET: &str = "cosm-quarantine-local";
    const VERIFIED_BUCKET: &str = "cosm-verified-local";
    const VALID_KEY: &str = "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png";
    const JOB_ID: &str = "22222222-2222-2222-2222-222222222222";

    fn build_dynamic_eicar_bytes() -> Vec<u8> {
        let parts: [&[u8]; 4] = [
            b"X5O!P%@AP[4\\PZX54(P^)7CC)7}",
            b"$EICAR",
            b"-STANDARD-ANTIVIRUS-TEST-FILE!",
            b"$H+H*",
        ];
        let payload = parts.concat();
        assert_eq!(payload.len(), 68);
        payload
    }

    #[derive(Clone)]
    struct MockObject {
        content_type: Option<String>,
        size_bytes: Option<u64>,
        custom_metadata: BTreeMap<String, String>,
        data: Vec<u8>,
    }

    type RewriteCall = (String, String, String, String);

    #[derive(Clone, Default)]
    struct MockStorage {
        objects: Arc<Mutex<HashMap<(String, String), MockObject>>>,
        delete_calls: Arc<Mutex<Vec<(String, String)>>>,
        rewrite_calls: Arc<Mutex<Vec<RewriteCall>>>,
        fail_metadata_transient: Arc<AtomicBool>,
        fail_rewrite_invalid_request: Arc<AtomicBool>,
    }

    impl MockStorage {
        fn put_obj(
            &self,
            bucket: &str,
            key: &str,
            content_type: Option<&str>,
            size_bytes: Option<u64>,
            custom_metadata: BTreeMap<String, String>,
            data: Vec<u8>,
        ) {
            self.objects.lock().expect("lock").insert(
                (bucket.to_owned(), key.to_owned()),
                MockObject {
                    content_type: content_type.map(str::to_owned),
                    size_bytes,
                    custom_metadata,
                    data,
                },
            );
        }

        fn exists(&self, bucket: &str, key: &str) -> bool {
            self.objects
                .lock()
                .expect("lock")
                .contains_key(&(bucket.to_owned(), key.to_owned()))
        }
    }

    impl StorageClient for MockStorage {
        type Stream = VecChunkStream;

        async fn get_object_metadata(
            &self,
            bucket: &str,
            object_key: &str,
        ) -> Result<Option<StoredObjectMetadata>, StorageError> {
            if self.fail_metadata_transient.load(Ordering::SeqCst) {
                return Err(StorageError::Transient("503 unavailable".to_owned()));
            }
            let obj = self
                .objects
                .lock()
                .expect("lock")
                .get(&(bucket.to_owned(), object_key.to_owned()))
                .cloned();
            Ok(obj.map(|o| StoredObjectMetadata {
                content_type: o.content_type,
                size_bytes: o.size_bytes.or(Some(o.data.len() as u64)),
                custom_metadata: o.custom_metadata,
            }))
        }

        async fn open_object_stream(
            &self,
            bucket: &str,
            object_key: &str,
        ) -> Result<Self::Stream, StorageError> {
            let obj = self
                .objects
                .lock()
                .expect("lock")
                .get(&(bucket.to_owned(), object_key.to_owned()))
                .cloned()
                .ok_or_else(|| StorageError::NotFound(object_key.to_owned()))?;
            Ok(VecChunkStream::from_bytes(&obj.data, 1024))
        }

        async fn rewrite_object(
            &self,
            src_bucket: &str,
            src_object_key: &str,
            dst_bucket: &str,
            dst_object_key: &str,
            content_type: &str,
            custom_metadata: &BTreeMap<String, String>,
        ) -> Result<StoredObjectMetadata, StorageError> {
            if self.fail_rewrite_invalid_request.load(Ordering::SeqCst) {
                return Err(StorageError::InvalidRequest("403 Forbidden".to_owned()));
            }
            self.rewrite_calls.lock().expect("lock").push((
                src_bucket.to_owned(),
                src_object_key.to_owned(),
                dst_bucket.to_owned(),
                dst_object_key.to_owned(),
            ));
            let src = self
                .objects
                .lock()
                .expect("lock")
                .get(&(src_bucket.to_owned(), src_object_key.to_owned()))
                .cloned()
                .ok_or_else(|| StorageError::NotFound(src_object_key.to_owned()))?;
            let meta = StoredObjectMetadata {
                content_type: Some(content_type.to_owned()),
                size_bytes: Some(src.data.len() as u64),
                custom_metadata: custom_metadata.clone(),
            };
            self.put_obj(
                dst_bucket,
                dst_object_key,
                Some(content_type),
                Some(src.data.len() as u64),
                custom_metadata.clone(),
                src.data,
            );
            Ok(meta)
        }

        async fn delete_object(&self, bucket: &str, object_key: &str) -> Result<(), StorageError> {
            self.delete_calls
                .lock()
                .expect("lock")
                .push((bucket.to_owned(), object_key.to_owned()));
            self.objects
                .lock()
                .expect("lock")
                .remove(&(bucket.to_owned(), object_key.to_owned()));
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct MockPubSub {
        queue: Arc<Mutex<VecDeque<ReceivedPubSubMessage>>>,
        published: Arc<Mutex<Vec<ScanResultMessage>>>,
        acked: Arc<Mutex<Vec<String>>>,
        deadline_updates: Arc<Mutex<Vec<(String, u32)>>>,
        fail_publish: Arc<AtomicBool>,
    }

    impl MockPubSub {
        fn enqueue_event(&self, ack_id: &str, event_type: Option<&str>, body: &str) {
            let mut attrs = HashMap::new();
            if let Some(et) = event_type {
                attrs.insert("eventType".to_owned(), et.to_owned());
            }
            self.queue
                .lock()
                .expect("lock")
                .push_back(ReceivedPubSubMessage {
                    ack_id: ack_id.to_owned(),
                    message_id: format!("msg-{ack_id}"),
                    delivery_attempt: Some(1),
                    attributes: attrs,
                    data: Ok(body.to_owned()),
                });
        }

        fn enqueue_with_attempt(&self, ack_id: &str, attempt: u32, body: &str) {
            let mut attrs = HashMap::new();
            attrs.insert(
                "eventType".to_owned(),
                EVENT_TYPE_OBJECT_FINALIZE.to_owned(),
            );
            self.queue
                .lock()
                .expect("lock")
                .push_back(ReceivedPubSubMessage {
                    ack_id: ack_id.to_owned(),
                    message_id: format!("msg-{ack_id}"),
                    delivery_attempt: Some(attempt),
                    attributes: attrs,
                    data: Ok(body.to_owned()),
                });
        }

        fn take_published(&self) -> Vec<ScanResultMessage> {
            self.published.lock().expect("lock").drain(..).collect()
        }
    }

    impl PubSubClient for MockPubSub {
        async fn pull(
            &self,
            _subscription: &str,
            _max_messages: u32,
        ) -> Result<Vec<ReceivedPubSubMessage>, PubSubError> {
            let mut q = self.queue.lock().expect("lock");
            Ok(q.pop_front().into_iter().collect())
        }

        async fn publish_json<T: serde::Serialize + Sync>(
            &self,
            _topic: &str,
            payload: &T,
        ) -> Result<(), PubSubError> {
            if self.fail_publish.load(Ordering::SeqCst) {
                return Err(PubSubError("publish failed".to_owned()));
            }
            let val = serde_json::to_value(payload).expect("serialize");
            let parsed: ScanResultMessage = serde_json::from_value(val).expect("deserialize");
            self.published.lock().expect("lock").push(parsed);
            Ok(())
        }

        async fn acknowledge(
            &self,
            _subscription: &str,
            ack_ids: &[String],
        ) -> Result<(), PubSubError> {
            self.acked
                .lock()
                .expect("lock")
                .extend(ack_ids.iter().cloned());
            Ok(())
        }

        async fn modify_ack_deadline(
            &self,
            _subscription: &str,
            ack_ids: &[String],
            ack_deadline_seconds: u32,
            _timeout: Duration,
        ) -> Result<(), PubSubError> {
            let mut updates = self.deadline_updates.lock().expect("lock");
            for id in ack_ids {
                updates.push((id.clone(), ack_deadline_seconds));
            }
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct MockScanner {
        calls: Arc<AtomicUsize>,
        transient_error: Arc<AtomicBool>,
        delay: Arc<Mutex<Option<Duration>>>,
        started_notify: Arc<Notify>,
        release_notify: Arc<Mutex<Option<Arc<Notify>>>>,
    }

    impl ClamdScanner for MockScanner {
        async fn scan_stream<S: ObjectChunkStream>(
            &self,
            mut stream: S,
            max_scan_size_bytes: u64,
        ) -> Result<StreamScanOutcome, ClamdError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started_notify.notify_waiters();

            let release = self.release_notify.lock().expect("lock").clone();
            if let Some(notify) = release {
                notify.notified().await;
            }
            let delay = *self.delay.lock().expect("lock");
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            if self.transient_error.load(Ordering::SeqCst) {
                return Err(ClamdError::Transient("clamd unreachable".to_owned()));
            }

            let mut data = Vec::new();
            while let Some(chunk) = stream
                .next_chunk()
                .await
                .map_err(|e| ClamdError::Transient(e.to_string()))?
            {
                data.extend_from_slice(&chunk);
                if data.len() as u64 > max_scan_size_bytes {
                    return Ok(StreamScanOutcome::SizeOutOfRange {
                        observed_bytes: data.len() as u64,
                    });
                }
            }
            if data.is_empty() {
                return Ok(StreamScanOutcome::SizeOutOfRange { observed_bytes: 0 });
            }

            let header = data[..data.len().min(12)].to_vec();
            let eicar = build_dynamic_eicar_bytes();
            if data == eicar {
                return Ok(StreamScanOutcome::Infected {
                    signature: "Win.Test.EICAR_HDB-1".to_owned(),
                    size_bytes: data.len() as u64,
                    header_bytes: header,
                });
            }

            Ok(StreamScanOutcome::Clean {
                size_bytes: data.len() as u64,
                header_bytes: header,
            })
        }
    }

    fn make_worker(
        storage: MockStorage,
        pubsub: MockPubSub,
        scanner: MockScanner,
        lease: WorkerLeaseSettings,
    ) -> VirusScanWorker<MockStorage, MockPubSub, MockScanner> {
        let config = Config::from_lookup(|_| None).expect("default config");
        let mut worker = VirusScanWorker::from_config(&config, storage, pubsub, scanner);
        worker.lease = lease;
        worker
    }

    fn fast_lease() -> WorkerLeaseSettings {
        WorkerLeaseSettings {
            nack_delay: Duration::ZERO,
            ..WorkerLeaseSettings::default()
        }
    }

    fn event_json(bucket: &str, name: &str, content_type: &str, size: u64) -> String {
        serde_json::json!({
            "bucket": bucket,
            "name": name,
            "contentType": content_type,
            "size": size.to_string(),
        })
        .to_string()
    }

    fn clean_meta(job_id: &str) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert(META_COSM_JOB_ID.to_owned(), job_id.to_owned());
        m.insert(
            META_COSM_SCAN_STATUS.to_owned(),
            SCAN_STATUS_CLEAN.to_owned(),
        );
        m
    }

    #[tokio::test]
    async fn filters_non_finalize_wrong_bucket_and_deletes_invalid_key_without_publishing() {
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        let scanner = MockScanner::default();
        let worker = make_worker(
            storage.clone(),
            pubsub.clone(),
            scanner.clone(),
            fast_lease(),
        );

        // 1. Non-OBJECT_FINALIZE silently Acked.
        pubsub.enqueue_event(
            "a1",
            Some("OBJECT_DELETE"),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", 10),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert_eq!(scanner.calls.load(Ordering::SeqCst), 0);
        assert!(pubsub.take_published().is_empty());

        // 2. Wrong bucket logged & Acked.
        pubsub.enqueue_event(
            "a2",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(VERIFIED_BUCKET, VALID_KEY, "image/png", 10),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(pubsub.take_published().is_empty());

        // 3. Invalid 5-segment key -> best-effort DELETE from quarantine + Ack, zero result publish.
        let bad_key = "not-valid/../evil.png";
        storage.put_obj(
            QUARANTINE_BUCKET,
            bad_key,
            Some("image/png"),
            Some(5),
            BTreeMap::new(),
            b"12345".to_vec(),
        );
        pubsub.enqueue_event(
            "a3",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, bad_key, "image/png", 5),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(!storage.exists(QUARANTINE_BUCKET, bad_key));
        assert!(pubsub.take_published().is_empty());
    }

    #[tokio::test]
    async fn promotes_clean_png_and_enforces_infected_over_mime_mismatch_priority() {
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        let scanner = MockScanner::default();
        let worker = make_worker(
            storage.clone(),
            pubsub.clone(),
            scanner.clone(),
            fast_lease(),
        );

        // Clean PNG flow.
        let png_bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        storage.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png_bytes.len() as u64),
            BTreeMap::new(),
            png_bytes.clone(),
        );
        pubsub.enqueue_event(
            "clean-1",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(
                QUARANTINE_BUCKET,
                VALID_KEY,
                "image/png",
                png_bytes.len() as u64,
            ),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(!storage.exists(QUARANTINE_BUCKET, VALID_KEY));
        assert!(storage.exists(VERIFIED_BUCKET, VALID_KEY));
        let clean_results = pubsub.take_published();
        assert_eq!(clean_results.len(), 1);
        assert_eq!(clean_results[0].status, SCAN_STATUS_CLEAN);
        assert_eq!(clean_results[0].bucket.as_deref(), Some(VERIFIED_BUCKET));

        // Priority 1 vs Priority 2: dynamic 68-byte EICAR uploaded as image/png (magic mismatch)
        // MUST emit `infected` (NOT content_type_mismatch) and never touch Verified bucket.
        let storage2 = MockStorage::default();
        let pubsub2 = MockPubSub::default();
        let scanner2 = MockScanner::default();
        let worker2 = make_worker(
            storage2.clone(),
            pubsub2.clone(),
            scanner2.clone(),
            fast_lease(),
        );

        let eicar = build_dynamic_eicar_bytes();
        storage2.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(eicar.len() as u64),
            BTreeMap::new(),
            eicar,
        );
        pubsub2.enqueue_event(
            "inf-1",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", 68),
        );
        assert_eq!(worker2.poll_once().await.expect("poll"), 1);
        assert!(!storage2.exists(QUARANTINE_BUCKET, VALID_KEY));
        assert!(!storage2.exists(VERIFIED_BUCKET, VALID_KEY));
        let inf_results = pubsub2.take_published();
        assert_eq!(inf_results.len(), 1);
        assert_eq!(inf_results[0].status, SCAN_STATUS_INFECTED);
        assert_eq!(
            inf_results[0].signature.as_deref(),
            Some("Win.Test.EICAR_HDB-1")
        );
        assert_eq!(
            inf_results[0].error_code.as_deref(),
            Some(ERROR_VIRUS_DETECTED)
        );
    }

    #[tokio::test]
    async fn rejects_mime_spoof_and_size_out_of_range_without_touching_verified() {
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        let scanner = MockScanner::default();
        let mut worker = make_worker(
            storage.clone(),
            pubsub.clone(),
            scanner.clone(),
            fast_lease(),
        );
        worker.max_scan_size_bytes = 100;

        // 1. clamd OK but HTML spoofed as image/png.
        let html = b"<!DOCTYPE html><html>hi</html>".to_vec();
        storage.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(html.len() as u64),
            BTreeMap::new(),
            html.clone(),
        );
        pubsub.enqueue_event(
            "spoof-1",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", html.len() as u64),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(!storage.exists(QUARANTINE_BUCKET, VALID_KEY));
        assert!(!storage.exists(VERIFIED_BUCKET, VALID_KEY));
        let r = pubsub.take_published();
        assert_eq!(r[0].status, SCAN_STATUS_FAILED);
        assert_eq!(
            r[0].error_code.as_deref(),
            Some(ERROR_CONTENT_TYPE_MISMATCH)
        );

        // 2. Zero-byte object.
        storage.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(0),
            BTreeMap::new(),
            vec![],
        );
        pubsub.enqueue_event(
            "zero-1",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", 0),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(!storage.exists(QUARANTINE_BUCKET, VALID_KEY));
        let r = pubsub.take_published();
        assert_eq!(
            r[0].error_code.as_deref(),
            Some(ERROR_FILE_SIZE_OUT_OF_RANGE)
        );

        // 3. Oversized object.
        let big = vec![0xAA; 101];
        storage.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(101),
            BTreeMap::new(),
            big,
        );
        pubsub.enqueue_event(
            "big-1",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", 101),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(!storage.exists(QUARANTINE_BUCKET, VALID_KEY));
        let r = pubsub.take_published();
        assert_eq!(
            r[0].error_code.as_deref(),
            Some(ERROR_FILE_SIZE_OUT_OF_RANGE)
        );
    }

    #[tokio::test]
    async fn recovers_all_four_crash_recovery_truth_table_states() {
        let png = b"\x89PNG\r\n\x1a\nbody".to_vec();

        // Pattern 2a: 200 & 200 with matching metadata -> skip clamd, delete quarantine, republish clean.
        let s1 = MockStorage::default();
        let p1 = MockPubSub::default();
        let c1 = MockScanner::default();
        let w1 = make_worker(s1.clone(), p1.clone(), c1.clone(), fast_lease());
        s1.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png.clone(),
        );
        s1.put_obj(
            VERIFIED_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            clean_meta(JOB_ID),
            png.clone(),
        );
        p1.enqueue_event(
            "r-200-200-ok",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(w1.poll_once().await.expect("poll"), 1);
        assert_eq!(c1.calls.load(Ordering::SeqCst), 0);
        assert!(!s1.exists(QUARANTINE_BUCKET, VALID_KEY));
        assert!(s1.exists(VERIFIED_BUCKET, VALID_KEY));
        assert_eq!(p1.take_published()[0].status, SCAN_STATUS_CLEAN);

        // Pattern 2b: 200 & 200 with mismatched metadata -> rescan and overwrite Verified.
        let s2 = MockStorage::default();
        let p2 = MockPubSub::default();
        let c2 = MockScanner::default();
        let w2 = make_worker(s2.clone(), p2.clone(), c2.clone(), fast_lease());
        s2.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png.clone(),
        );
        s2.put_obj(
            VERIFIED_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            clean_meta("other-job"),
            png.clone(),
        );
        p2.enqueue_event(
            "r-200-200-mismatch",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(w2.poll_once().await.expect("poll"), 1);
        assert_eq!(c2.calls.load(Ordering::SeqCst), 1);
        assert_eq!(s2.rewrite_calls.lock().expect("lock").len(), 1);
        assert_eq!(p2.take_published()[0].status, SCAN_STATUS_CLEAN);

        // Pattern 3a: 404 & 200 matching metadata -> reconstruct clean.
        let s3 = MockStorage::default();
        let p3 = MockPubSub::default();
        let c3 = MockScanner::default();
        let w3 = make_worker(s3.clone(), p3.clone(), c3.clone(), fast_lease());
        s3.put_obj(
            VERIFIED_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            clean_meta(JOB_ID),
            png.clone(),
        );
        p3.enqueue_event(
            "r-404-200-ok",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(w3.poll_once().await.expect("poll"), 1);
        assert_eq!(c3.calls.load(Ordering::SeqCst), 0);
        assert_eq!(p3.take_published()[0].status, SCAN_STATUS_CLEAN);

        // Pattern 3b: 404 & 200 mismatched metadata -> failed(verified_metadata_mismatch).
        let s4 = MockStorage::default();
        let p4 = MockPubSub::default();
        let c4 = MockScanner::default();
        let w4 = make_worker(s4.clone(), p4.clone(), c4.clone(), fast_lease());
        s4.put_obj(
            VERIFIED_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            clean_meta("wrong-job"),
            png.clone(),
        );
        p4.enqueue_event(
            "r-404-200-mismatch",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(w4.poll_once().await.expect("poll"), 1);
        let r4 = p4.take_published();
        assert_eq!(r4[0].status, SCAN_STATUS_FAILED);
        assert_eq!(
            r4[0].error_code.as_deref(),
            Some(ERROR_VERIFIED_METADATA_MISMATCH)
        );

        // Pattern 4: 404 & 404 -> failed(quarantine_object_missing_or_deleted).
        let s5 = MockStorage::default();
        let p5 = MockPubSub::default();
        let c5 = MockScanner::default();
        let w5 = make_worker(s5, p5.clone(), c5, fast_lease());
        p5.enqueue_event(
            "r-404-404",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(w5.poll_once().await.expect("poll"), 1);
        let r5 = p5.take_published();
        assert_eq!(r5[0].status, SCAN_STATUS_FAILED);
        assert_eq!(
            r5[0].error_code.as_deref(),
            Some(ERROR_QUARANTINE_MISSING_OR_DELETED)
        );
    }

    #[tokio::test]
    async fn preserves_quarantine_and_nacks_on_transient_errors_with_strict_fallback_boundary() {
        let png = b"\x89PNG\r\n\x1a\nbody".to_vec();
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        let scanner = MockScanner::default();
        scanner.transient_error.store(true, Ordering::SeqCst);
        let lease = WorkerLeaseSettings {
            max_delivery_attempts_fallback: 10,
            nack_delay: Duration::ZERO,
            ..WorkerLeaseSettings::default()
        };
        let worker = make_worker(storage.clone(), pubsub.clone(), scanner.clone(), lease);

        storage.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png.clone(),
        );

        // deliveryAttempt == 10 must STILL Nack (strict `>` inequality).
        pubsub.enqueue_with_attempt(
            "t-eq",
            10,
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 0);
        assert!(storage.exists(QUARANTINE_BUCKET, VALID_KEY));
        assert!(pubsub.take_published().is_empty());
        assert_eq!(
            pubsub.deadline_updates.lock().expect("lock").as_slice(),
            &[("t-eq".to_owned(), 0)]
        );

        // deliveryAttempt == 11 (> 10) publishes failed fallback and Acks.
        pubsub.enqueue_with_attempt(
            "t-gt",
            11,
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        let r = pubsub.take_published();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].status, SCAN_STATUS_FAILED);
        assert_eq!(
            r[0].error_code.as_deref(),
            Some(ERROR_DELIVERY_ATTEMPTS_EXCEEDED)
        );
    }

    #[tokio::test]
    async fn renews_lease_during_scan_skips_in_flight_duplicate_and_nacks_on_shutdown_grace_expiry()
    {
        let png = b"\x89PNG\r\n\x1a\nbody".to_vec();
        let storage = MockStorage::default();
        storage.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png.clone(),
        );
        let pubsub = MockPubSub::default();
        let scanner = MockScanner::default();
        *scanner.delay.lock().expect("lock") = Some(Duration::from_millis(120));

        let lease = WorkerLeaseSettings {
            lease_extension_secs: 30,
            renew_interval: Duration::from_millis(30),
            modify_deadline_timeout: Duration::from_millis(500),
            max_lease_duration: Duration::from_secs(5),
            shutdown_grace: Duration::from_millis(40),
            max_delivery_attempts_fallback: 10,
            nack_delay: Duration::ZERO,
        };
        let worker = make_worker(
            storage.clone(),
            pubsub.clone(),
            scanner.clone(),
            lease.clone(),
        );

        pubsub.enqueue_event(
            "lease-1",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", png.len() as u64),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert!(
            pubsub
                .deadline_updates
                .lock()
                .expect("lock")
                .iter()
                .any(|(id, secs)| id == "lease-1" && *secs == 30),
            "expected at least one lease extension heartbeat"
        );

        // Duplicate in-flight guard check.
        let s_dup = MockStorage::default();
        s_dup.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png.clone(),
        );
        let p_dup = MockPubSub::default();
        let c_dup = MockScanner::default();
        let release = Arc::new(Notify::new());
        *c_dup.release_notify.lock().expect("lock") = Some(Arc::clone(&release));
        let w_dup = Arc::new(make_worker(s_dup, p_dup.clone(), c_dup.clone(), lease));

        let (_tx, mut rx1) = watch::channel(false);
        let (_tx2, mut rx2) = watch::channel(false);
        let msg1 = ReceivedPubSubMessage {
            ack_id: "dup-1".to_owned(),
            message_id: "m1".to_owned(),
            delivery_attempt: Some(1),
            attributes: HashMap::new(),
            data: Ok(event_json(
                QUARANTINE_BUCKET,
                VALID_KEY,
                "image/png",
                png.len() as u64,
            )),
        };
        let msg2 = ReceivedPubSubMessage {
            ack_id: "dup-2".to_owned(),
            message_id: "m2".to_owned(),
            delivery_attempt: Some(1),
            attributes: HashMap::new(),
            data: Ok(event_json(
                QUARANTINE_BUCKET,
                VALID_KEY,
                "image/png",
                png.len() as u64,
            )),
        };
        let w_clone = Arc::clone(&w_dup);
        let t1 = tokio::spawn(async move { w_clone.handle_message(msg1, &mut rx1).await });
        c_dup.started_notify.notified().await;
        assert_eq!(
            w_dup.handle_message(msg2, &mut rx2).await,
            MessageDisposition::SkippedInFlight
        );
        release.notify_waiters();
        assert_eq!(t1.await.expect("join"), MessageDisposition::Acked);

        // Graceful shutdown expiry sends explicit Nack (ackDeadlineSeconds=0).
        let s_sd = MockStorage::default();
        s_sd.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png.clone(),
        );
        let p_sd = MockPubSub::default();
        let c_sd = MockScanner::default();
        let hold = Arc::new(Notify::new());
        *c_sd.release_notify.lock().expect("lock") = Some(Arc::clone(&hold));
        let sd_worker = Arc::new(make_worker(
            s_sd,
            p_sd.clone(),
            c_sd.clone(),
            WorkerLeaseSettings {
                shutdown_grace: Duration::from_millis(30),
                renew_interval: Duration::from_millis(50),
                nack_delay: Duration::ZERO,
                ..WorkerLeaseSettings::default()
            },
        ));
        let (sd_tx, mut sd_rx) = watch::channel(false);
        let sd_msg = ReceivedPubSubMessage {
            ack_id: "sd-1".to_owned(),
            message_id: "msd".to_owned(),
            delivery_attempt: Some(1),
            attributes: HashMap::new(),
            data: Ok(event_json(
                QUARANTINE_BUCKET,
                VALID_KEY,
                "image/png",
                png.len() as u64,
            )),
        };
        let sd_task =
            tokio::spawn(async move { sd_worker.handle_message(sd_msg, &mut sd_rx).await });
        c_sd.started_notify.notified().await;
        let _ = sd_tx.send(true);
        assert_eq!(sd_task.await.expect("join"), MessageDisposition::Nacked);
        assert!(
            p_sd.deadline_updates
                .lock()
                .expect("lock")
                .iter()
                .any(|(id, secs)| id == "sd-1" && *secs == 0),
            "expected explicit Nack (ackDeadlineSeconds=0) after shutdown grace expired"
        );
    }

    #[tokio::test]
    async fn preserves_quarantine_on_rewrite_403_and_handles_poison_fallback_and_stops_heartbeat() {
        let png = b"\x89PNG\r\n\x1a\nbody".to_vec();

        // 1. Storage 403/InvalidRequest during rewrite MUST keep Quarantine intact and Nack.
        let s = MockStorage::default();
        s.fail_rewrite_invalid_request.store(true, Ordering::SeqCst);
        s.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(png.len() as u64),
            BTreeMap::new(),
            png,
        );
        let p = MockPubSub::default();
        let c = MockScanner::default();
        let w = make_worker(s.clone(), p.clone(), c, fast_lease());
        p.enqueue_event(
            "iam-403",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", 12),
        );
        assert_eq!(w.poll_once().await.expect("poll"), 0);
        assert!(s.exists(QUARANTINE_BUCKET, VALID_KEY));
        assert!(!s.exists(VERIFIED_BUCKET, VALID_KEY));
        assert!(p.take_published().is_empty());
        assert_eq!(
            p.deadline_updates.lock().expect("lock").as_slice(),
            &[("iam-403".to_owned(), 0)]
        );

        // 2. Poison message: Nack at deliveryAttempt == 10, Ack with zero result publish at 11.
        let p2 = MockPubSub::default();
        let w2 = make_worker(
            MockStorage::default(),
            p2.clone(),
            MockScanner::default(),
            WorkerLeaseSettings {
                max_delivery_attempts_fallback: 10,
                nack_delay: Duration::ZERO,
                ..WorkerLeaseSettings::default()
            },
        );
        p2.queue
            .lock()
            .expect("lock")
            .push_back(ReceivedPubSubMessage {
                ack_id: "poison-10".to_owned(),
                message_id: "m-p10".to_owned(),
                delivery_attempt: Some(10),
                attributes: HashMap::new(),
                data: Err("invalid base64 payload".to_owned()),
            });
        assert_eq!(w2.poll_once().await.expect("poll"), 0);
        assert!(p2.take_published().is_empty());
        assert_eq!(
            p2.deadline_updates.lock().expect("lock").as_slice(),
            &[("poison-10".to_owned(), 0)]
        );

        p2.queue
            .lock()
            .expect("lock")
            .push_back(ReceivedPubSubMessage {
                ack_id: "poison-11".to_owned(),
                message_id: "m-p11".to_owned(),
                delivery_attempt: Some(11),
                attributes: HashMap::new(),
                data: Ok("{not-json".to_owned()),
            });
        assert_eq!(w2.poll_once().await.expect("poll"), 1);
        assert!(p2.take_published().is_empty());
        assert_eq!(
            p2.acked.lock().expect("lock").as_slice(),
            &["poison-11".to_owned()]
        );

        // 3. No lease extension heartbeat fires after Ack.
        let s3 = MockStorage::default();
        s3.put_obj(
            QUARANTINE_BUCKET,
            VALID_KEY,
            Some("image/png"),
            Some(12),
            BTreeMap::new(),
            b"\x89PNG\r\n\x1a\nbody".to_vec(),
        );
        let p3 = MockPubSub::default();
        let w3 = make_worker(
            s3,
            p3.clone(),
            MockScanner::default(),
            WorkerLeaseSettings {
                renew_interval: Duration::from_millis(20),
                nack_delay: Duration::ZERO,
                ..WorkerLeaseSettings::default()
            },
        );
        p3.enqueue_event(
            "hb-stop",
            Some(EVENT_TYPE_OBJECT_FINALIZE),
            &event_json(QUARANTINE_BUCKET, VALID_KEY, "image/png", 12),
        );
        assert_eq!(w3.poll_once().await.expect("poll"), 1);
        let count_after_ack = p3.deadline_updates.lock().expect("lock").len();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            p3.deadline_updates.lock().expect("lock").len(),
            count_after_ack,
            "lease heartbeat must stop before Ack and not fire afterwards"
        );
    }
}
