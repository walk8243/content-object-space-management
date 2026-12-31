use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::Config;
use crate::protocol::{
    ConversionJobMessage, ConversionResultMessage, DEFAULT_MAX_LONG_EDGE, META_COSM_HEIGHT,
    META_COSM_JOB_ID, META_COSM_OUTPUT_FILENAME, META_COSM_TOTAL_SIZE_BYTES, META_COSM_WIDTH,
    TARGET_TYPE_THUMBNAIL_PNG, THUMBNAIL_CONTENT_TYPE, THUMBNAIL_FILENAME, THUMBNAIL_FORMAT_PNG,
};
use crate::pubsub::{PubSubClient, ReceivedPubSubMessage};
use crate::storage::{StorageClient, StoredObjectMetadata};
use crate::thumbnail::{MAX_ALLOWED_LONG_EDGE, generate_thumbnail_png};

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
enum MessageDisposition {
    Acked,
    Nacked,
    SkippedInFlight,
}

enum JobExecutionOutcome {
    TerminalPublished,
    TransientFailure { reason: String },
}

enum SupervisedOutcome {
    Finished {
        outcome: JobExecutionOutcome,
        shutting_down: bool,
    },
    MaxLeaseExceeded {
        shutting_down: bool,
    },
    ShutdownGraceExceeded,
}

struct ActiveJobGuard {
    active_jobs: Arc<Mutex<HashSet<String>>>,
    job_id: String,
}

impl ActiveJobGuard {
    fn try_acquire(active_jobs: &Arc<Mutex<HashSet<String>>>, job_id: String) -> Option<Self> {
        let mut guard = active_jobs.lock().unwrap_or_else(|err| err.into_inner());
        if !guard.insert(job_id.clone()) {
            return None;
        }
        Some(Self {
            active_jobs: Arc::clone(active_jobs),
            job_id,
        })
    }
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        let mut guard = self
            .active_jobs
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        guard.remove(&self.job_id);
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

    /// Signals stop and waits for any in-flight renewal HTTP call to settle before Ack/Nack.
    async fn stop(self) {
        let _ = self.stop_tx.send(true);
        if let Err(err) = self.handle.await {
            tracing::warn!(error = %err, "lease heartbeat task join failed");
        }
    }

    /// Bounded stop used only when Graceful Shutdown expires so Nack still runs before SIGKILL.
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

pub struct ConversionWorker<S, P> {
    storage: S,
    pubsub: Arc<P>,
    active_jobs: Arc<Mutex<HashSet<String>>>,
    verified_bucket: String,
    jobs_subscription: String,
    results_topic: String,
    poll_interval: Duration,
    lease: WorkerLeaseSettings,
}

impl<S, P> ConversionWorker<S, P>
where
    S: StorageClient,
    P: PubSubClient + 'static,
{
    pub fn from_config(config: &Config, storage: S, pubsub: P) -> Self {
        Self {
            storage,
            pubsub: Arc::new(pubsub),
            active_jobs: Arc::new(Mutex::new(HashSet::new())),
            verified_bucket: config.verified_bucket.clone(),
            jobs_subscription: config.jobs_subscription.clone(),
            results_topic: config.results_topic.clone(),
            poll_interval: Duration::from_millis(config.poll_interval_ms),
            lease: WorkerLeaseSettings::from_config(config),
        }
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        let mut consecutive_failures: u32 = 0;
        tracing::info!(
            subscription = %self.jobs_subscription,
            results_topic = %self.results_topic,
            verified_bucket = %self.verified_bucket,
            lease_extension_secs = self.lease.lease_extension_secs,
            renew_interval_ms = self.lease.renew_interval.as_millis() as u64,
            max_lease_duration_secs = self.lease.max_lease_duration.as_secs(),
            shutdown_grace_secs = self.lease.shutdown_grace.as_secs(),
            max_delivery_attempts_fallback = self.lease.max_delivery_attempts_fallback,
            "conversion worker loop started"
        );

        loop {
            if *shutdown.borrow() {
                break;
            }

            let pull_result = tokio::select! {
                res = self.pubsub.pull(&self.jobs_subscription, MAX_PULL_MESSAGES) => res,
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
                            subscription = %self.jobs_subscription,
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
                            subscription = %self.jobs_subscription,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %err,
                            "failed to pull conversion jobs; backing off"
                        );
                    } else {
                        tracing::debug!(
                            subscription = %self.jobs_subscription,
                            consecutive_failures,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %err,
                            "still unable to pull conversion jobs"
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
                    tracing::info!("conversion worker loop stopped");
                    return;
                }
                let _ = self.handle_message(message, &mut shutdown).await;
            }
        }

        tracing::info!("conversion worker loop stopped");
    }

    pub async fn poll_once(&self) -> Result<usize, String> {
        let (_tx, mut shutdown) = watch::channel(false);
        let messages = self
            .pubsub
            .pull(&self.jobs_subscription, MAX_PULL_MESSAGES)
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

        let raw_json = match data {
            Ok(data) => data,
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

        let job: ConversionJobMessage = match serde_json::from_str(&raw_json) {
            Ok(job) => job,
            Err(err) => {
                return self
                    .handle_poison_message(
                        &ack_id,
                        &message_id,
                        delivery_attempt,
                        &attributes,
                        &format!("unparseable conversion job JSON: {err}"),
                        shutdown,
                    )
                    .await;
            }
        };

        if job.job_id.trim().is_empty()
            || job.space_id.trim().is_empty()
            || job.object_id.trim().is_empty()
        {
            return self
                .handle_poison_message(
                    &ack_id,
                    &message_id,
                    delivery_attempt,
                    &attributes,
                    "missing required jobId/spaceId/objectId",
                    shutdown,
                )
                .await;
        }

        // Layer 1 idempotency: prevent duplicate in-process work without premature Ack or Nack spin.
        let Some(_active_guard) =
            ActiveJobGuard::try_acquire(&self.active_jobs, job.job_id.clone())
        else {
            tracing::warn!(
                job_id = %job.job_id,
                message_id = %message_id,
                "job already running in this worker process; skipping duplicate without ack or immediate nack"
            );
            return MessageDisposition::SkippedInFlight;
        };

        let heartbeat = LeaseHeartbeat::spawn(
            Arc::clone(&self.pubsub),
            self.jobs_subscription.clone(),
            ack_id.clone(),
            job.job_id.clone(),
            self.lease.lease_extension_secs,
            self.lease.renew_interval,
            self.lease.modify_deadline_timeout,
        );

        let supervised = {
            let max_lease_deadline = Instant::now() + self.lease.max_lease_duration;
            let job_fut = self.execute_job(&job);
            tokio::pin!(job_fut);

            if *shutdown.borrow() {
                let grace_deadline =
                    (Instant::now() + self.lease.shutdown_grace).min(max_lease_deadline);
                tokio::select! {
                    outcome = &mut job_fut => SupervisedOutcome::Finished {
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
                    outcome = &mut job_fut => SupervisedOutcome::Finished {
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
                                job_id = %job.job_id,
                                grace_secs = self.lease.shutdown_grace.as_secs(),
                                "shutdown requested during job execution; waiting within grace period while keeping lease alive"
                            );
                            tokio::select! {
                                outcome = &mut job_fut => SupervisedOutcome::Finished {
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
                            // Unreachable when shutdown transitions only false -> true, but remain safe.
                            tokio::select! {
                                outcome = &mut job_fut => SupervisedOutcome::Finished {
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
                outcome: JobExecutionOutcome::TerminalPublished,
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
                outcome: JobExecutionOutcome::TransientFailure { reason },
                shutting_down,
            } => {
                self.finish_transient_failure(
                    heartbeat,
                    &job,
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
                    "job exceeded max lease duration of {}s",
                    self.lease.max_lease_duration.as_secs()
                );
                tracing::error!(job_id = %job.job_id, %reason, "aborting stuck conversion job");
                self.finish_transient_failure(
                    heartbeat,
                    &job,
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
                    job_id = %job.job_id,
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

    async fn execute_job(&self, job: &ConversionJobMessage) -> JobExecutionOutcome {
        let max_long_edge = match validate_job(job, &self.verified_bucket) {
            Ok(edge) => edge,
            Err(reason) => {
                tracing::warn!(job_id = %job.job_id, reason = %reason, "invalid conversion job");
                return self.publish_failed(job, reason).await;
            }
        };

        // Layer 2 idempotency: skip reconversion if the committed target object already carries matching cosmJobId.
        match self
            .storage
            .get_object_metadata(&job.target_bucket, &job.target_object_key)
            .await
        {
            Ok(Some(meta)) => {
                if meta
                    .custom_metadata
                    .get(META_COSM_JOB_ID)
                    .is_some_and(|val| val == &job.job_id)
                {
                    let ready_event = build_ready_from_metadata(job, &meta);
                    if let Err(err) = self
                        .pubsub
                        .publish_json(&self.results_topic, &ready_event)
                        .await
                    {
                        tracing::error!(
                            job_id = %job.job_id,
                            error = %err,
                            "failed to republish ready event for already-converted object; will retry"
                        );
                        return JobExecutionOutcome::TransientFailure {
                            reason: format!("failed to republish ready event: {err}"),
                        };
                    }
                    tracing::info!(
                        job_id = %job.job_id,
                        object_id = %job.object_id,
                        target_key = %job.target_object_key,
                        "skipped reconversion via Cloud Storage metadata pre-check and republished ready"
                    );
                    return JobExecutionOutcome::TerminalPublished;
                }
                tracing::info!(
                    job_id = %job.job_id,
                    target_key = %job.target_object_key,
                    "existing target object missing matching cosmJobId metadata; proceeding with conversion overwrite"
                );
            }
            Ok(None) => {}
            Err(err) if err.is_permanent() => {
                tracing::warn!(
                    job_id = %job.job_id,
                    error = %err,
                    "permanent storage error while checking target object metadata"
                );
                return self.publish_failed(job, err.to_string()).await;
            }
            Err(err) => {
                tracing::error!(
                    job_id = %job.job_id,
                    error = %err,
                    "transient storage error while checking target object metadata"
                );
                return JobExecutionOutcome::TransientFailure {
                    reason: err.to_string(),
                };
            }
        }

        // Best-effort processing status notification after validation and GCS non-existence check.
        let processing_event = ConversionResultMessage::processing(job);
        if let Err(err) = self
            .pubsub
            .publish_json(&self.results_topic, &processing_event)
            .await
        {
            tracing::warn!(
                job_id = %job.job_id,
                error = %err,
                "failed to publish processing status (best-effort); continuing conversion"
            );
        }

        let source_bytes = match self
            .storage
            .download_object(&job.source_bucket, &job.source_object_key)
            .await
        {
            Ok(bytes) => bytes,
            Err(err) if err.is_permanent() => {
                tracing::warn!(
                    job_id = %job.job_id,
                    error = %err,
                    "permanent storage error while downloading source image"
                );
                return self.publish_failed(job, err.to_string()).await;
            }
            Err(err) => {
                tracing::error!(
                    job_id = %job.job_id,
                    error = %err,
                    "transient storage error while downloading source image"
                );
                return JobExecutionOutcome::TransientFailure {
                    reason: err.to_string(),
                };
            }
        };

        let thumb_result = tokio::task::spawn_blocking(move || {
            generate_thumbnail_png(&source_bytes, max_long_edge)
        })
        .await;

        let generated = match thumb_result {
            Ok(Ok(thumb)) => thumb,
            Ok(Err(err)) => {
                tracing::warn!(
                    job_id = %job.job_id,
                    error = %err,
                    "thumbnail generation failed"
                );
                return self.publish_failed(job, err.to_string()).await;
            }
            Err(join_err) => {
                tracing::error!(
                    job_id = %job.job_id,
                    error = %join_err,
                    "thumbnail worker task panicked"
                );
                return JobExecutionOutcome::TransientFailure {
                    reason: format!("thumbnail worker task panicked: {join_err}"),
                };
            }
        };

        let output_filename = extract_output_filename(&job.target_object_key);
        let size_bytes = generated.png_bytes.len() as u64;
        let mut custom_metadata = BTreeMap::new();
        custom_metadata.insert(META_COSM_JOB_ID.to_owned(), job.job_id.clone());
        custom_metadata.insert(META_COSM_WIDTH.to_owned(), generated.width.to_string());
        custom_metadata.insert(META_COSM_HEIGHT.to_owned(), generated.height.to_string());
        custom_metadata.insert(
            META_COSM_OUTPUT_FILENAME.to_owned(),
            output_filename.clone(),
        );
        custom_metadata.insert(
            META_COSM_TOTAL_SIZE_BYTES.to_owned(),
            size_bytes.to_string(),
        );

        if let Err(err) = self
            .storage
            .upload_object(
                &job.target_bucket,
                &job.target_object_key,
                THUMBNAIL_CONTENT_TYPE,
                &custom_metadata,
                generated.png_bytes,
            )
            .await
        {
            if err.is_permanent() {
                tracing::warn!(
                    job_id = %job.job_id,
                    error = %err,
                    "permanent storage error while uploading thumbnail"
                );
                return self.publish_failed(job, err.to_string()).await;
            }
            tracing::error!(
                job_id = %job.job_id,
                error = %err,
                "transient storage error while uploading thumbnail"
            );
            return JobExecutionOutcome::TransientFailure {
                reason: err.to_string(),
            };
        }

        let ready_event = ConversionResultMessage::ready(
            job,
            job.target_object_key.clone(),
            output_filename,
            size_bytes,
            generated.width,
            generated.height,
        );

        if let Err(err) = self
            .pubsub
            .publish_json(&self.results_topic, &ready_event)
            .await
        {
            tracing::error!(
                job_id = %job.job_id,
                error = %err,
                "failed to publish ready conversion result"
            );
            return JobExecutionOutcome::TransientFailure {
                reason: format!("failed to publish ready conversion result: {err}"),
            };
        }

        tracing::info!(
            job_id = %job.job_id,
            object_id = %job.object_id,
            target_key = %job.target_object_key,
            size_bytes,
            width = generated.width,
            height = generated.height,
            "conversion job completed"
        );
        JobExecutionOutcome::TerminalPublished
    }

    async fn publish_failed(
        &self,
        job: &ConversionJobMessage,
        reason: String,
    ) -> JobExecutionOutcome {
        let failed_event = ConversionResultMessage::failed(job, reason.clone());
        if let Err(err) = self
            .pubsub
            .publish_json(&self.results_topic, &failed_event)
            .await
        {
            tracing::error!(
                job_id = %job.job_id,
                error = %err,
                "failed to publish failed conversion result"
            );
            return JobExecutionOutcome::TransientFailure {
                reason: format!("failed to publish failed conversion result: {err}"),
            };
        }
        JobExecutionOutcome::TerminalPublished
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_transient_failure(
        &self,
        heartbeat: LeaseHeartbeat,
        job: &ConversionJobMessage,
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
            let failed_event = ConversionResultMessage::failed(job, fallback_reason);
            match self
                .pubsub
                .publish_json(&self.results_topic, &failed_event)
                .await
            {
                Ok(()) => {
                    tracing::error!(
                        job_id = %job.job_id,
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
                    // Never Ack a parseable job if failed-event publishing did not succeed.
                    tracing::error!(
                        job_id = %job.job_id,
                        delivery_attempt = ?delivery_attempt,
                        error = %err,
                        "deliveryAttempt exceeded local fallback limit but failed event publish failed; Nacking instead of Acking"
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
                "poison conversion job exceeded local fallback limit; acknowledging after logging"
            );
            let _ = self.ack_one(ack_id).await;
            return MessageDisposition::Acked;
        }

        tracing::warn!(
            message_id = %message_id,
            delivery_attempt = ?delivery_attempt,
            ?attributes,
            reason = %reason,
            "poison conversion job received; Nacking toward DLQ"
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
        if let Err(err) = self.pubsub.acknowledge(&self.jobs_subscription, &ids).await {
            tracing::warn!(error = %err, "failed to acknowledge conversion job message");
            return false;
        }
        true
    }

    async fn nack_one(&self, ack_id: &str, timeout: Duration) -> bool {
        let ids = [ack_id.to_owned()];
        if let Err(err) = self
            .pubsub
            .modify_ack_deadline(&self.jobs_subscription, &ids, 0, timeout)
            .await
        {
            tracing::warn!(error = %err, "failed to explicitly Nack conversion job message");
            return false;
        }
        true
    }
}

fn extract_output_filename(target_object_key: &str) -> String {
    target_object_key
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(THUMBNAIL_FILENAME)
        .to_owned()
}

fn build_ready_from_metadata(
    job: &ConversionJobMessage,
    meta: &StoredObjectMetadata,
) -> ConversionResultMessage {
    let output_filename = meta
        .custom_metadata
        .get(META_COSM_OUTPUT_FILENAME)
        .filter(|s| !s.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| extract_output_filename(&job.target_object_key));
    let content_type = meta
        .content_type
        .clone()
        .or_else(|| Some(THUMBNAIL_CONTENT_TYPE.to_owned()));
    let size_bytes = meta
        .custom_metadata
        .get(META_COSM_TOTAL_SIZE_BYTES)
        .and_then(|v| v.trim().parse::<u64>().ok())
        .or(meta.size_bytes);
    let width = meta
        .custom_metadata
        .get(META_COSM_WIDTH)
        .and_then(|v| v.trim().parse::<u32>().ok());
    let height = meta
        .custom_metadata
        .get(META_COSM_HEIGHT)
        .and_then(|v| v.trim().parse::<u32>().ok());

    ConversionResultMessage::ready_with_metadata(
        job,
        job.target_object_key.clone(),
        output_filename,
        content_type,
        size_bytes,
        width,
        height,
    )
}

fn validate_job(job: &ConversionJobMessage, verified_bucket: &str) -> Result<u32, String> {
    if job.target_type != TARGET_TYPE_THUMBNAIL_PNG {
        return Err(format!("unsupported targetType '{}'", job.target_type));
    }
    if !is_clean_single_segment(&job.space_id)
        || !is_clean_single_segment(&job.object_id)
        || !is_clean_single_segment(&job.job_id)
    {
        return Err(
            "spaceId, objectId, and jobId must be valid single-segment identifiers".to_owned(),
        );
    }
    if job.source_bucket.trim().is_empty()
        || job.source_object_key.trim().is_empty()
        || job.target_bucket.trim().is_empty()
        || job.target_object_key.trim().is_empty()
    {
        return Err("source/target bucket and object keys must not be empty".to_owned());
    }
    if job.source_bucket != verified_bucket || job.target_bucket != verified_bucket {
        return Err(format!(
            "sourceBucket and targetBucket must match verified bucket '{verified_bucket}'"
        ));
    }
    if !has_clean_relative_segments(&job.source_object_key) {
        return Err("sourceObjectKey contains disallowed path segments".to_owned());
    }
    let expected_source_prefix = format!("{}/{}/", job.space_id, job.object_id);
    if !job.source_object_key.starts_with(&expected_source_prefix) {
        return Err(format!(
            "sourceObjectKey must start with object prefix '{expected_source_prefix}'"
        ));
    }
    if !has_clean_relative_segments(&job.target_object_key) || job.target_object_key.contains("..")
    {
        return Err("targetObjectKey contains disallowed path segments".to_owned());
    }
    let expected_prefix = format!(
        "{}/{}/{}/{}/",
        job.space_id, job.object_id, TARGET_TYPE_THUMBNAIL_PNG, job.job_id
    );
    let Some(target_filename) = job.target_object_key.strip_prefix(&expected_prefix) else {
        return Err(format!(
            "targetObjectKey must start with immutable prefix '{expected_prefix}'"
        ));
    };
    if !is_clean_single_segment(target_filename) {
        return Err(
            "targetObjectKey must end with a single non-empty filename after immutable prefix"
                .to_owned(),
        );
    }

    let max_long_edge = match &job.params {
        Some(params) => {
            if !params.format.eq_ignore_ascii_case(THUMBNAIL_FORMAT_PNG) {
                return Err(format!("unsupported output format '{}'", params.format));
            }
            params.max_long_edge
        }
        None => DEFAULT_MAX_LONG_EDGE,
    };
    if max_long_edge == 0 || max_long_edge > MAX_ALLOWED_LONG_EDGE {
        return Err(format!(
            "maxLongEdge must be between 1 and {MAX_ALLOWED_LONG_EDGE}, got {max_long_edge}"
        ));
    }
    Ok(max_long_edge)
}

fn is_clean_single_segment(value: &str) -> bool {
    !value.is_empty()
        && value == value.trim()
        && value != "."
        && value != ".."
        && !value
            .chars()
            .any(|c| c == '/' || c == '\\' || c.is_control())
}

fn has_clean_relative_segments(key: &str) -> bool {
    !key.is_empty()
        && key == key.trim()
        && !key.chars().any(|c| c == '\\' || c.is_control())
        && !key
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
}

fn compute_backoff_duration(consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(5);
    let ms = INITIAL_BACKOFF_MS.saturating_mul(1u64 << shift);
    Duration::from_millis(ms.min(MAX_BACKOFF_MS))
}

async fn wait_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        () = tokio::time::sleep(duration) => false,
        changed = shutdown.changed() => {
            changed.is_err() || *shutdown.borrow()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::{Json, Router};
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use image::{ImageBuffer, ImageFormat, Rgb};
    use serde::Serialize;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    use super::{
        ActiveJobGuard, ConversionWorker, MessageDisposition, WorkerLeaseSettings,
        compute_backoff_duration, validate_job,
    };
    use crate::protocol::{
        ConversionJobMessage, ConversionParams, ConversionResultMessage, META_COSM_HEIGHT,
        META_COSM_JOB_ID, META_COSM_OUTPUT_FILENAME, META_COSM_TOTAL_SIZE_BYTES, META_COSM_WIDTH,
        TARGET_TYPE_THUMBNAIL_PNG,
    };
    use crate::pubsub::{GcpHttpPubSubClient, PubSubClient, PubSubError, ReceivedPubSubMessage};
    use crate::storage::{StorageClient, StorageError, StoredObjectMetadata};

    #[derive(Clone)]
    struct MockObject {
        content_type: String,
        metadata: BTreeMap<String, String>,
        data: Vec<u8>,
    }

    #[derive(Clone, Default)]
    struct MockStorage {
        objects: Arc<Mutex<HashMap<String, MockObject>>>,
        download_count: Arc<AtomicUsize>,
        upload_count: Arc<AtomicUsize>,
        download_delay: Arc<Mutex<Option<Duration>>>,
        fail_download_transient: Arc<Mutex<bool>>,
        fail_upload_transient: Arc<Mutex<bool>>,
    }

    impl MockStorage {
        fn insert_raw(&self, full_key: &str, data: Vec<u8>) {
            self.objects.lock().expect("lock").insert(
                full_key.to_owned(),
                MockObject {
                    content_type: "image/png".to_owned(),
                    metadata: BTreeMap::new(),
                    data,
                },
            );
        }

        fn insert_with_metadata(
            &self,
            full_key: &str,
            content_type: &str,
            metadata: BTreeMap<String, String>,
            data: Vec<u8>,
        ) {
            self.objects.lock().expect("lock").insert(
                full_key.to_owned(),
                MockObject {
                    content_type: content_type.to_owned(),
                    metadata,
                    data,
                },
            );
        }
    }

    impl StorageClient for MockStorage {
        async fn get_object_metadata(
            &self,
            bucket: &str,
            object_key: &str,
        ) -> Result<Option<StoredObjectMetadata>, StorageError> {
            let found = self
                .objects
                .lock()
                .expect("lock")
                .get(&format!("{bucket}/{object_key}"))
                .cloned();
            Ok(found.map(|obj| StoredObjectMetadata {
                content_type: Some(obj.content_type),
                size_bytes: Some(obj.data.len() as u64),
                custom_metadata: obj.metadata,
            }))
        }

        async fn download_object(
            &self,
            bucket: &str,
            object_key: &str,
        ) -> Result<Vec<u8>, StorageError> {
            self.download_count.fetch_add(1, Ordering::SeqCst);
            let delay = *self.download_delay.lock().expect("lock");
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            if *self.fail_download_transient.lock().expect("lock") {
                return Err(StorageError::Transient("timeout".to_owned()));
            }
            self.objects
                .lock()
                .expect("lock")
                .get(&format!("{bucket}/{object_key}"))
                .map(|obj| obj.data.clone())
                .ok_or_else(|| StorageError::NotFound(object_key.to_owned()))
        }

        async fn upload_object(
            &self,
            bucket: &str,
            object_key: &str,
            content_type: &str,
            custom_metadata: &BTreeMap<String, String>,
            data: Vec<u8>,
        ) -> Result<(), StorageError> {
            self.upload_count.fetch_add(1, Ordering::SeqCst);
            if *self.fail_upload_transient.lock().expect("lock") {
                return Err(StorageError::Transient("503".to_owned()));
            }
            self.objects.lock().expect("lock").insert(
                format!("{bucket}/{object_key}"),
                MockObject {
                    content_type: content_type.to_owned(),
                    metadata: custom_metadata.clone(),
                    data,
                },
            );
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct MockPubSub {
        incoming: Arc<Mutex<Vec<ReceivedPubSubMessage>>>,
        published: Arc<Mutex<Vec<ConversionResultMessage>>>,
        acked: Arc<Mutex<Vec<String>>>,
        nacked: Arc<Mutex<Vec<(String, Duration)>>>,
        extended: Arc<Mutex<Vec<(String, u32)>>>,
        fail_pull: Arc<Mutex<bool>>,
        fail_publish: Arc<Mutex<bool>>,
        fail_processing_publish: Arc<Mutex<bool>>,
    }

    impl PubSubClient for MockPubSub {
        async fn pull(
            &self,
            _subscription: &str,
            _max_messages: u32,
        ) -> Result<Vec<ReceivedPubSubMessage>, PubSubError> {
            if *self.fail_pull.lock().expect("lock") {
                return Err(PubSubError("connection refused".to_owned()));
            }
            let mut guard = self.incoming.lock().expect("lock");
            Ok(std::mem::take(&mut *guard))
        }

        async fn publish_json<T: Serialize + Sync>(
            &self,
            _topic: &str,
            payload: &T,
        ) -> Result<(), PubSubError> {
            let val = serde_json::to_value(payload).expect("serialize");
            let parsed: ConversionResultMessage =
                serde_json::from_value(val).expect("deserialize result");
            if parsed.status == "processing" && *self.fail_processing_publish.lock().expect("lock")
            {
                return Err(PubSubError("processing publish error".to_owned()));
            }
            if *self.fail_publish.lock().expect("lock") {
                return Err(PubSubError("publish error".to_owned()));
            }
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
            timeout: Duration,
        ) -> Result<(), PubSubError> {
            if ack_deadline_seconds == 0 {
                let mut nacked = self.nacked.lock().expect("lock");
                for id in ack_ids {
                    nacked.push((id.clone(), timeout));
                }
            } else {
                let mut ext = self.extended.lock().expect("lock");
                for id in ack_ids {
                    ext.push((id.clone(), ack_deadline_seconds));
                }
            }
            Ok(())
        }
    }

    fn sample_png(width: u32, height: u32) -> Vec<u8> {
        let img = ImageBuffer::from_fn(width, height, |x, y| Rgb([x as u8, y as u8, 128]));
        let mut out = Vec::new();
        img.write_to(&mut Cursor::new(&mut out), ImageFormat::Png)
            .expect("encode png");
        out
    }

    fn sample_job(job_id: &str, target_type: &str) -> ConversionJobMessage {
        ConversionJobMessage {
            job_id: job_id.to_owned(),
            space_id: "space-1".to_owned(),
            object_id: "obj-1".to_owned(),
            target_type: target_type.to_owned(),
            source_bucket: "cosm-verified-local".to_owned(),
            source_object_key: "space-1/obj-1/original/orig-1/photo.png".to_owned(),
            source_content_type: Some("image/png".to_owned()),
            target_bucket: "cosm-verified-local".to_owned(),
            target_object_key: format!("space-1/obj-1/thumbnail_png/{job_id}/thumbnail.png"),
            params: Some(ConversionParams::default()),
            requested_at: Some("2026-12-29T00:00:00Z".to_owned()),
        }
    }

    fn msg(
        ack_id: &str,
        message_id: &str,
        delivery_attempt: Option<u32>,
        data: Result<String, String>,
    ) -> ReceivedPubSubMessage {
        ReceivedPubSubMessage {
            ack_id: ack_id.to_owned(),
            message_id: message_id.to_owned(),
            delivery_attempt,
            attributes: HashMap::new(),
            data,
        }
    }

    fn fast_lease_settings() -> WorkerLeaseSettings {
        WorkerLeaseSettings {
            lease_extension_secs: 60,
            renew_interval: Duration::from_millis(25),
            modify_deadline_timeout: Duration::from_secs(2),
            max_lease_duration: Duration::from_secs(5),
            shutdown_grace: Duration::from_millis(120),
            max_delivery_attempts_fallback: 10,
            nack_delay: Duration::ZERO,
        }
    }

    fn make_worker(
        storage: MockStorage,
        pubsub: MockPubSub,
        lease: WorkerLeaseSettings,
    ) -> ConversionWorker<MockStorage, MockPubSub> {
        ConversionWorker {
            storage,
            pubsub: Arc::new(pubsub),
            active_jobs: Arc::new(Mutex::new(HashSet::new())),
            verified_bucket: "cosm-verified-local".to_owned(),
            jobs_subscription: "cosm-conversion-jobs-worker".to_owned(),
            results_topic: "cosm-conversion-results".to_owned(),
            poll_interval: Duration::from_millis(50),
            lease,
        }
    }

    #[test]
    fn validate_job_enforces_verified_bucket_immutable_paths_and_param_bounds() {
        let valid = sample_job("job-1", TARGET_TYPE_THUMBNAIL_PNG);
        assert_eq!(validate_job(&valid, "cosm-verified-local"), Ok(320));

        let mut trailing_slash = valid.clone();
        trailing_slash.target_object_key = "space-1/obj-1/thumbnail_png/job-1/".to_owned();
        assert!(validate_job(&trailing_slash, "cosm-verified-local").is_err());

        let mut leading_slash = valid.clone();
        leading_slash.target_object_key =
            "/space-1/obj-1/thumbnail_png/job-1/thumbnail.png".to_owned();
        assert!(validate_job(&leading_slash, "cosm-verified-local").is_err());

        let mut nested = valid.clone();
        nested.target_object_key = "space-1/obj-1/thumbnail_png/job-1/sub/thumbnail.png".to_owned();
        assert!(validate_job(&nested, "cosm-verified-local").is_err());

        let mut traversal = valid.clone();
        traversal.target_object_key = "space-1/obj-1/thumbnail_png/job-1/..".to_owned();
        assert!(validate_job(&traversal, "cosm-verified-local").is_err());

        let mut cross_space_source = valid.clone();
        cross_space_source.source_object_key = "space-2/obj-1/original/orig-1/photo.png".to_owned();
        assert!(validate_job(&cross_space_source, "cosm-verified-local").is_err());

        let mut quarantine_source = valid.clone();
        quarantine_source.source_bucket = "cosm-quarantine-local".to_owned();
        assert!(validate_job(&quarantine_source, "cosm-verified-local").is_err());

        let mut other_target_bucket = valid.clone();
        other_target_bucket.target_bucket = "untrusted-bucket".to_owned();
        assert!(validate_job(&other_target_bucket, "cosm-verified-local").is_err());

        let mut zero_edge = valid;
        zero_edge.params = Some(ConversionParams {
            max_long_edge: 0,
            format: "png".to_owned(),
        });
        assert!(validate_job(&zero_edge, "cosm-verified-local").is_err());
    }

    #[tokio::test]
    async fn processes_valid_job_emits_processing_uploads_metadata_and_ready() {
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(640, 480),
        );
        let pubsub = MockPubSub::default();
        let job = sample_job("job-ok", TARGET_TYPE_THUMBNAIL_PNG);
        pubsub.incoming.lock().expect("lock").push(msg(
            "ack-ok",
            "m-1",
            Some(1),
            Ok(serde_json::to_string(&job).expect("json")),
        ));

        let worker = make_worker(storage.clone(), pubsub.clone(), fast_lease_settings());
        let acked = worker.poll_once().await.expect("poll");
        assert_eq!(acked, 1);

        let uploaded = storage
            .objects
            .lock()
            .expect("lock")
            .get("cosm-verified-local/space-1/obj-1/thumbnail_png/job-ok/thumbnail.png")
            .cloned()
            .expect("thumbnail should be uploaded");
        assert!(uploaded.data.starts_with(b"\x89PNG\r\n\x1a\n"));
        assert_eq!(
            uploaded.metadata.get(META_COSM_JOB_ID).map(String::as_str),
            Some("job-ok")
        );
        assert_eq!(
            uploaded.metadata.get(META_COSM_WIDTH).map(String::as_str),
            Some("320")
        );
        assert_eq!(
            uploaded.metadata.get(META_COSM_HEIGHT).map(String::as_str),
            Some("240")
        );
        assert_eq!(
            uploaded
                .metadata
                .get(META_COSM_OUTPUT_FILENAME)
                .map(String::as_str),
            Some("thumbnail.png")
        );
        assert_eq!(
            uploaded
                .metadata
                .get(META_COSM_TOTAL_SIZE_BYTES)
                .map(String::as_str),
            Some(uploaded.data.len().to_string().as_str())
        );

        let results = pubsub.published.lock().expect("lock");
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].status, "processing");
        assert_eq!(results[1].status, "ready");
        assert_eq!(results[1].width, Some(320));
        assert_eq!(results[1].height, Some(240));
        assert_eq!(results[1].size_bytes, Some(uploaded.data.len() as u64));
        assert_eq!(results[1].output_filename.as_deref(), Some("thumbnail.png"));
        assert_eq!(*pubsub.acked.lock().expect("lock"), vec!["ack-ok"]);
    }

    #[tokio::test]
    async fn continues_conversion_when_best_effort_processing_publish_fails() {
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(640, 480),
        );
        let pubsub = MockPubSub::default();
        *pubsub.fail_processing_publish.lock().expect("lock") = true;
        let job = sample_job("job-proc-fail", TARGET_TYPE_THUMBNAIL_PNG);
        pubsub.incoming.lock().expect("lock").push(msg(
            "ack-pf",
            "m-pf",
            Some(1),
            Ok(serde_json::to_string(&job).expect("json")),
        ));

        let worker = make_worker(storage, pubsub.clone(), fast_lease_settings());
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        let results = pubsub.published.lock().expect("lock");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, "ready");
    }

    #[tokio::test]
    async fn skips_reconversion_via_gcs_metadata_and_handles_missing_optional_fields() {
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        let job = sample_job("job-skip", TARGET_TYPE_THUMBNAIL_PNG);

        // Pre-populate output with matching cosmJobId, omitting optional width/height/totalSizeBytes.
        let mut meta = BTreeMap::new();
        meta.insert(META_COSM_JOB_ID.to_owned(), "job-skip".to_owned());
        storage.insert_with_metadata(
            "cosm-verified-local/space-1/obj-1/thumbnail_png/job-skip/thumbnail.png",
            "image/png",
            meta,
            b"already-converted-bytes".to_vec(),
        );

        pubsub.incoming.lock().expect("lock").push(msg(
            "ack-skip",
            "m-skip",
            Some(2),
            Ok(serde_json::to_string(&job).expect("json")),
        ));

        let worker = make_worker(storage.clone(), pubsub.clone(), fast_lease_settings());
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert_eq!(storage.download_count.load(Ordering::SeqCst), 0);
        assert_eq!(storage.upload_count.load(Ordering::SeqCst), 0);

        let results = pubsub.published.lock().expect("lock");
        assert_eq!(results.len(), 1, "must not emit processing when skipping");
        assert_eq!(results[0].status, "ready");
        assert_eq!(results[0].size_bytes, Some(23));
        assert_eq!(results[0].width, None);
        assert_eq!(results[0].height, None);
        assert_eq!(results[0].output_filename.as_deref(), Some("thumbnail.png"));
        assert_eq!(*pubsub.acked.lock().expect("lock"), vec!["ack-skip"]);
    }

    #[tokio::test]
    async fn overwrites_when_existing_gcs_object_lacks_cosm_job_id_metadata() {
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(640, 480),
        );
        // Existing output from legacy worker has no cosmJobId metadata.
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/thumbnail_png/job-legacy/thumbnail.png",
            b"legacy-bytes".to_vec(),
        );

        let pubsub = MockPubSub::default();
        let job = sample_job("job-legacy", TARGET_TYPE_THUMBNAIL_PNG);
        pubsub.incoming.lock().expect("lock").push(msg(
            "ack-legacy",
            "m-legacy",
            Some(2),
            Ok(serde_json::to_string(&job).expect("json")),
        ));

        let worker = make_worker(storage.clone(), pubsub.clone(), fast_lease_settings());
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        assert_eq!(storage.download_count.load(Ordering::SeqCst), 1);
        assert_eq!(storage.upload_count.load(Ordering::SeqCst), 1);
        let updated = storage
            .objects
            .lock()
            .expect("lock")
            .get("cosm-verified-local/space-1/obj-1/thumbnail_png/job-legacy/thumbnail.png")
            .cloned()
            .expect("updated object");
        assert_eq!(
            updated.metadata.get(META_COSM_JOB_ID).map(String::as_str),
            Some("job-legacy")
        );
    }

    #[tokio::test]
    async fn handles_permanent_poison_transient_and_local_fallback_safety_valve() {
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            b"corrupt".to_vec(),
        );
        let pubsub = MockPubSub::default();

        let corrupt_job = sample_job("job-corrupt", TARGET_TYPE_THUMBNAIL_PNG);
        let bad_type_job = sample_job("job-badtype", "hls_720p");
        pubsub.incoming.lock().expect("lock").extend([
            // Category ③ poison (below fallback=10): MUST be Nacked, NOT silently Acked.
            msg("ack-poison", "m-poison", Some(5), Ok("{broken".to_owned())),
            // Category ① permanent errors: failed published + Acked.
            msg(
                "ack-corrupt",
                "m-corrupt",
                Some(1),
                Ok(serde_json::to_string(&corrupt_job).expect("json")),
            ),
            msg(
                "ack-badtype",
                "m-badtype",
                Some(1),
                Ok(serde_json::to_string(&bad_type_job).expect("json")),
            ),
        ]);

        let worker = make_worker(storage.clone(), pubsub.clone(), fast_lease_settings());
        let (_tx, mut shutdown) = watch::channel(false);
        let batch = pubsub.pull("sub", 10).await.expect("pull");
        let dispositions: Vec<_> = futures_seq(&worker, batch, &mut shutdown).await;
        assert_eq!(
            dispositions,
            vec![
                MessageDisposition::Nacked,
                MessageDisposition::Acked,
                MessageDisposition::Acked,
            ]
        );
        assert!(
            !pubsub
                .acked
                .lock()
                .expect("lock")
                .contains(&"ack-poison".to_owned())
        );
        assert!(
            pubsub
                .nacked
                .lock()
                .expect("lock")
                .iter()
                .any(|(id, _)| id == "ack-poison")
        );

        // Poison exceeding strict fallback (11 > 10): Acked after structured error log.
        assert_eq!(
            worker
                .handle_message(
                    msg(
                        "ack-poison-fb",
                        "m-pfb",
                        Some(11),
                        Err("bad b64".to_owned())
                    ),
                    &mut shutdown
                )
                .await,
            MessageDisposition::Acked
        );

        // Category ② transient at deliveryAttempt == 10 (NOT > 10): MUST Nack.
        *storage.fail_download_transient.lock().expect("lock") = true;
        assert_eq!(
            worker
                .handle_message(
                    msg(
                        "ack-t-10",
                        "m-t-10",
                        Some(10),
                        Ok(serde_json::to_string(&sample_job(
                            "job-t10",
                            TARGET_TYPE_THUMBNAIL_PNG
                        ))
                        .expect("json")),
                    ),
                    &mut shutdown
                )
                .await,
            MessageDisposition::Nacked
        );

        // Category ② transient at deliveryAttempt == 11 (> 10) with publish OK: publishes failed + Ack.
        assert_eq!(
            worker
                .handle_message(
                    msg(
                        "ack-t-11-ok",
                        "m-t-11-ok",
                        Some(11),
                        Ok(serde_json::to_string(&sample_job(
                            "job-t11",
                            TARGET_TYPE_THUMBNAIL_PNG
                        ))
                        .expect("json")),
                    ),
                    &mut shutdown
                )
                .await,
            MessageDisposition::Acked
        );
        assert!(
            pubsub
                .published
                .lock()
                .expect("lock")
                .iter()
                .any(|r| r.job_id == "job-t11" && r.status == "failed")
        );

        // Category ② transient at deliveryAttempt == 11 (> 10) when failed publish FAILS: MUST Nack (never Ack).
        *pubsub.fail_publish.lock().expect("lock") = true;
        assert_eq!(
            worker
                .handle_message(
                    msg(
                        "ack-t-11-failpub",
                        "m-t-11-fp",
                        Some(11),
                        Ok(serde_json::to_string(&sample_job(
                            "job-t11-fp",
                            TARGET_TYPE_THUMBNAIL_PNG
                        ))
                        .expect("json")),
                    ),
                    &mut shutdown
                )
                .await,
            MessageDisposition::Nacked
        );
        assert!(
            !pubsub
                .acked
                .lock()
                .expect("lock")
                .contains(&"ack-t-11-failpub".to_owned())
        );
    }

    async fn futures_seq(
        worker: &ConversionWorker<MockStorage, MockPubSub>,
        messages: Vec<ReceivedPubSubMessage>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Vec<MessageDisposition> {
        let mut out = Vec::with_capacity(messages.len());
        for m in messages {
            out.push(worker.handle_message(m, shutdown).await);
        }
        out
    }

    #[tokio::test]
    async fn active_job_guard_skips_in_process_duplicates_and_releases_on_drop() {
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(64, 64),
        );
        let pubsub = MockPubSub::default();
        let worker = make_worker(storage, pubsub.clone(), fast_lease_settings());
        let (_tx, mut shutdown) = watch::channel(false);

        let held = ActiveJobGuard::try_acquire(&worker.active_jobs, "job-dup".to_owned())
            .expect("first acquire succeeds");
        let job = sample_job("job-dup", TARGET_TYPE_THUMBNAIL_PNG);
        let disp = worker
            .handle_message(
                msg(
                    "ack-dup",
                    "m-dup",
                    Some(2),
                    Ok(serde_json::to_string(&job).expect("json")),
                ),
                &mut shutdown,
            )
            .await;
        assert_eq!(disp, MessageDisposition::SkippedInFlight);
        assert!(pubsub.acked.lock().expect("lock").is_empty());
        assert!(pubsub.nacked.lock().expect("lock").is_empty());
        assert!(pubsub.extended.lock().expect("lock").is_empty());

        // Panic safety: dropping guard inside unwind still releases job_id.
        drop(held);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _g = ActiveJobGuard::try_acquire(&worker.active_jobs, "job-dup".to_owned())
                .expect("re-acquire after drop");
            panic!("simulated panic");
        }));
        assert!(panicked.is_err());
        assert!(worker.active_jobs.lock().expect("lock").is_empty());
    }

    #[tokio::test]
    async fn max_lease_timeout_aborts_job_and_nacks_explicitly() {
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(64, 64),
        );
        *storage.download_delay.lock().expect("lock") = Some(Duration::from_millis(500));

        let pubsub = MockPubSub::default();
        let mut lease = fast_lease_settings();
        lease.renew_interval = Duration::from_millis(20);
        lease.max_lease_duration = Duration::from_millis(90);
        let worker = make_worker(storage, pubsub.clone(), lease);

        let (_tx, mut shutdown) = watch::channel(false);
        let job = sample_job("job-timeout", TARGET_TYPE_THUMBNAIL_PNG);
        let disp = worker
            .handle_message(
                msg(
                    "ack-timeout",
                    "m-timeout",
                    Some(1),
                    Ok(serde_json::to_string(&job).expect("json")),
                ),
                &mut shutdown,
            )
            .await;

        assert_eq!(disp, MessageDisposition::Nacked);
        assert!(
            !pubsub.extended.lock().expect("lock").is_empty(),
            "heartbeat should have extended lease before timeout"
        );
        assert!(
            pubsub
                .nacked
                .lock()
                .expect("lock")
                .iter()
                .any(|(id, _)| id == "ack-timeout")
        );
        assert!(worker.active_jobs.lock().expect("lock").is_empty());
    }

    #[tokio::test]
    async fn graceful_shutdown_completes_within_grace_and_nacks_when_exceeded() {
        // Case 1: finishes within shutdown_grace -> Acked.
        let storage_fast = MockStorage::default();
        storage_fast.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(64, 64),
        );
        *storage_fast.download_delay.lock().expect("lock") = Some(Duration::from_millis(60));
        let pubsub_fast = MockPubSub::default();
        let mut lease_fast = fast_lease_settings();
        lease_fast.shutdown_grace = Duration::from_millis(300);
        lease_fast.renew_interval = Duration::from_millis(20);
        let worker_fast = Arc::new(make_worker(storage_fast, pubsub_fast.clone(), lease_fast));
        let (tx1, mut rx1) = watch::channel(false);
        let j1 = sample_job("job-grace-ok", TARGET_TYPE_THUMBNAIL_PNG);
        let wf = Arc::clone(&worker_fast);
        let h1 = tokio::spawn(async move {
            wf.handle_message(
                msg(
                    "ack-grace-ok",
                    "m-go",
                    Some(1),
                    Ok(serde_json::to_string(&j1).expect("json")),
                ),
                &mut rx1,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        tx1.send(true).expect("shutdown");
        assert_eq!(h1.await.expect("join"), MessageDisposition::Acked);
        assert!(
            !pubsub_fast.extended.lock().expect("lock").is_empty(),
            "heartbeat should stay alive during grace window"
        );

        // Case 2: exceeds shutdown_grace -> aborted and Nacked with short timeout (<= 5s).
        let storage_slow = MockStorage::default();
        storage_slow.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(64, 64),
        );
        *storage_slow.download_delay.lock().expect("lock") = Some(Duration::from_millis(600));
        let pubsub_slow = MockPubSub::default();
        let mut lease_slow = fast_lease_settings();
        lease_slow.shutdown_grace = Duration::from_millis(60);
        lease_slow.modify_deadline_timeout = Duration::from_secs(10);
        lease_slow.nack_delay = Duration::from_secs(5); // Must be skipped on shutdown!
        let worker_slow = Arc::new(make_worker(storage_slow, pubsub_slow.clone(), lease_slow));
        let (tx2, mut rx2) = watch::channel(false);
        let j2 = sample_job("job-grace-exp", TARGET_TYPE_THUMBNAIL_PNG);
        let ws = Arc::clone(&worker_slow);
        let h2 = tokio::spawn(async move {
            ws.handle_message(
                msg(
                    "ack-grace-exp",
                    "m-ge",
                    Some(1),
                    Ok(serde_json::to_string(&j2).expect("json")),
                ),
                &mut rx2,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        tx2.send(true).expect("shutdown");
        let disp = tokio::time::timeout(Duration::from_secs(1), h2)
            .await
            .expect("shutdown Nack must not sleep nack_delay")
            .expect("join");
        assert_eq!(disp, MessageDisposition::Nacked);
        let nacks = pubsub_slow.nacked.lock().expect("lock");
        assert_eq!(nacks.len(), 1);
        assert_eq!(nacks[0].0, "ack-grace-exp");
        assert!(nacks[0].1 <= Duration::from_secs(5));
    }

    #[derive(Clone, Default)]
    struct OrderedMockPubSubState {
        events: Arc<Mutex<Vec<String>>>,
        next_job: Arc<Mutex<Option<String>>>,
        extend_delay: Arc<Mutex<Option<Duration>>>,
    }

    async fn ordered_pull(State(state): State<OrderedMockPubSubState>) -> Json<Value> {
        let maybe_job = state.next_job.lock().expect("lock").take();
        if let Some(job_json) = maybe_job {
            return Json(json!({
                "receivedMessages": [{
                    "ackId": "ack-ordered",
                    "deliveryAttempt": 1,
                    "message": {
                        "messageId": "m-ordered",
                        "data": STANDARD.encode(job_json)
                    }
                }]
            }));
        }
        Json(json!({}))
    }

    async fn ordered_publish(
        State(state): State<OrderedMockPubSubState>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        if let Some(b64) = body["messages"][0]["data"].as_str()
            && let Ok(bytes) = STANDARD.decode(b64)
            && let Ok(v) = serde_json::from_slice::<Value>(&bytes)
            && let Some(status) = v.get("status").and_then(Value::as_str)
        {
            state
                .events
                .lock()
                .expect("lock")
                .push(format!("publish:{status}"));
        }
        StatusCode::OK
    }

    async fn ordered_modify(
        State(state): State<OrderedMockPubSubState>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        let deadline = body["ackDeadlineSeconds"].as_u64().unwrap_or(0);
        if deadline > 0 {
            let delay = *state.extend_delay.lock().expect("lock");
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            state
                .events
                .lock()
                .expect("lock")
                .push(format!("extend:{deadline}"));
        } else {
            state.events.lock().expect("lock").push("nack".to_owned());
        }
        StatusCode::OK
    }

    async fn ordered_ack(State(state): State<OrderedMockPubSubState>) -> StatusCode {
        state.events.lock().expect("lock").push("ack".to_owned());
        StatusCode::OK
    }

    #[tokio::test]
    async fn heartbeat_stops_completely_before_ack_or_nack_over_http() {
        let state = OrderedMockPubSubState::default();
        *state.extend_delay.lock().expect("lock") = Some(Duration::from_millis(60));
        let app = Router::new()
            .route(
                "/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-worker:pull",
                post(ordered_pull),
            )
            .route(
                "/v1/projects/cosm-local/topics/cosm-conversion-results:publish",
                post(ordered_publish),
            )
            .route(
                "/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-worker:modifyAckDeadline",
                post(ordered_modify),
            )
            .route(
                "/v1/projects/cosm-local/subscriptions/cosm-conversion-jobs-worker:acknowledge",
                post(ordered_ack),
            )
            .with_state(state.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let pubsub = GcpHttpPubSubClient::new(format!("http://{addr}"), "cosm-local")
            .expect("http pubsub client");
        let storage = MockStorage::default();
        storage.insert_raw(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png",
            sample_png(128, 96),
        );
        *storage.download_delay.lock().expect("lock") = Some(Duration::from_millis(55));

        let lease = WorkerLeaseSettings {
            lease_extension_secs: 60,
            renew_interval: Duration::from_millis(25),
            modify_deadline_timeout: Duration::from_secs(2),
            max_lease_duration: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(1),
            max_delivery_attempts_fallback: 10,
            nack_delay: Duration::ZERO,
        };
        let worker = ConversionWorker {
            storage: storage.clone(),
            pubsub: Arc::new(pubsub),
            active_jobs: Arc::new(Mutex::new(HashSet::new())),
            verified_bucket: "cosm-verified-local".to_owned(),
            jobs_subscription: "cosm-conversion-jobs-worker".to_owned(),
            results_topic: "cosm-conversion-results".to_owned(),
            poll_interval: Duration::from_millis(20),
            lease,
        };

        // Run success path with an in-flight slow extend call finishing right as conversion finishes.
        *state.next_job.lock().expect("lock") = Some(
            serde_json::to_string(&sample_job("job-ord-ack", TARGET_TYPE_THUMBNAIL_PNG))
                .expect("json"),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 1);
        tokio::time::sleep(Duration::from_millis(120)).await;

        let ack_events = state.events.lock().expect("lock").clone();
        let ack_pos = ack_events
            .iter()
            .position(|e| e == "ack")
            .expect("ack must exist");
        assert!(
            ack_events[..ack_pos].iter().any(|e| e == "extend:60"),
            "expected at least one extend before ack: {ack_events:?}"
        );
        assert!(
            !ack_events[ack_pos + 1..]
                .iter()
                .any(|e| e.starts_with("extend:")),
            "no lease extension may arrive after ack: {ack_events:?}"
        );

        // Run transient failure path and verify zero extensions after nack.
        state.events.lock().expect("lock").clear();
        *storage.fail_download_transient.lock().expect("lock") = true;
        *state.next_job.lock().expect("lock") = Some(
            serde_json::to_string(&sample_job("job-ord-nack", TARGET_TYPE_THUMBNAIL_PNG))
                .expect("json"),
        );
        assert_eq!(worker.poll_once().await.expect("poll"), 0);
        tokio::time::sleep(Duration::from_millis(120)).await;

        let nack_events = state.events.lock().expect("lock").clone();
        let nack_pos = nack_events
            .iter()
            .position(|e| e == "nack")
            .expect("nack must exist");
        assert!(
            nack_events[..nack_pos].iter().any(|e| e == "extend:60"),
            "expected at least one extend before nack: {nack_events:?}"
        );
        assert!(
            !nack_events[nack_pos + 1..]
                .iter()
                .any(|e| e.starts_with("extend:")),
            "no lease extension may arrive after nack: {nack_events:?}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn backs_off_on_pull_errors_and_stops_immediately_on_shutdown() {
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        *pubsub.fail_pull.lock().expect("lock") = true;
        let worker = make_worker(storage, pubsub, fast_lease_settings());

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            worker.run(rx).await;
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(true).expect("send shutdown");
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("worker should stop promptly")
            .expect("join");

        assert_eq!(compute_backoff_duration(1), Duration::from_secs(1));
        assert_eq!(compute_backoff_duration(2), Duration::from_secs(2));
        assert_eq!(compute_backoff_duration(10), Duration::from_secs(30));
    }
}
