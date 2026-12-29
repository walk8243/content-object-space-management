use std::time::Duration;

use tokio::sync::watch;

use crate::Config;
use crate::protocol::{
    ConversionJobMessage, ConversionResultMessage, DEFAULT_MAX_LONG_EDGE,
    TARGET_TYPE_THUMBNAIL_PNG, THUMBNAIL_CONTENT_TYPE, THUMBNAIL_FILENAME, THUMBNAIL_FORMAT_PNG,
};
use crate::pubsub::{PubSubClient, ReceivedPubSubMessage};
use crate::storage::StorageClient;
use crate::thumbnail::generate_thumbnail_png;

pub const MAX_BACKOFF_MS: u64 = 30_000;
const INITIAL_BACKOFF_MS: u64 = 1_000;
const MAX_PULL_MESSAGES: u32 = 1;

pub struct ConversionWorker<S, P> {
    storage: S,
    pubsub: P,
    jobs_subscription: String,
    results_topic: String,
    poll_interval: Duration,
}

impl<S, P> ConversionWorker<S, P>
where
    S: StorageClient,
    P: PubSubClient,
{
    pub fn from_config(config: &Config, storage: S, pubsub: P) -> Self {
        Self {
            storage,
            pubsub,
            jobs_subscription: config.jobs_subscription.clone(),
            results_topic: config.results_topic.clone(),
            poll_interval: Duration::from_millis(config.poll_interval_ms),
        }
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        let mut consecutive_failures: u32 = 0;
        tracing::info!(
            subscription = %self.jobs_subscription,
            results_topic = %self.results_topic,
            "conversion worker loop started"
        );

        loop {
            if *shutdown.borrow() {
                break;
            }

            let messages = match self
                .pubsub
                .pull(&self.jobs_subscription, MAX_PULL_MESSAGES)
                .await
            {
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

            for message in messages {
                if self.handle_message(message).await {
                    // Already acknowledged or discarded.
                }
            }
        }

        tracing::info!("conversion worker loop stopped");
    }

    pub async fn poll_once(&self) -> Result<usize, String> {
        let messages = self
            .pubsub
            .pull(&self.jobs_subscription, MAX_PULL_MESSAGES)
            .await
            .map_err(|err| err.to_string())?;
        let mut acked = 0;
        for message in messages {
            if self.handle_message(message).await {
                acked += 1;
            }
        }
        Ok(acked)
    }

    async fn handle_message(&self, message: ReceivedPubSubMessage) -> bool {
        let raw_json = match message.data {
            Ok(data) => data,
            Err(reason) => {
                tracing::warn!(
                    message_id = %message.message_id,
                    reason = %reason,
                    "discarding undecodable conversion job message"
                );
                return self.ack_one(&message.ack_id).await;
            }
        };

        let job: ConversionJobMessage = match serde_json::from_str(&raw_json) {
            Ok(job) => job,
            Err(err) => {
                tracing::warn!(
                    message_id = %message.message_id,
                    error = %err,
                    "discarding unparseable conversion job message"
                );
                return self.ack_one(&message.ack_id).await;
            }
        };

        if job.job_id.trim().is_empty()
            || job.space_id.trim().is_empty()
            || job.object_id.trim().is_empty()
        {
            tracing::warn!(
                message_id = %message.message_id,
                job_id = %job.job_id,
                "discarding conversion job message with missing required IDs"
            );
            return self.ack_one(&message.ack_id).await;
        }

        let max_long_edge = match validate_job(&job) {
            Ok(edge) => edge,
            Err(reason) => {
                tracing::warn!(job_id = %job.job_id, reason = %reason, "invalid conversion job");
                return self
                    .publish_failed_and_ack(&job, &message.ack_id, reason)
                    .await;
            }
        };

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
                return self
                    .publish_failed_and_ack(&job, &message.ack_id, err.to_string())
                    .await;
            }
            Err(err) => {
                tracing::error!(
                    job_id = %job.job_id,
                    error = %err,
                    "transient storage error while downloading source image; leaving unacknowledged"
                );
                return false;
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
                return self
                    .publish_failed_and_ack(&job, &message.ack_id, err.to_string())
                    .await;
            }
            Err(join_err) => {
                tracing::error!(
                    job_id = %job.job_id,
                    error = %join_err,
                    "thumbnail worker task panicked; leaving unacknowledged"
                );
                return false;
            }
        };

        let size_bytes = generated.png_bytes.len() as u64;
        if let Err(err) = self
            .storage
            .upload_object(
                &job.target_bucket,
                &job.target_object_key,
                THUMBNAIL_CONTENT_TYPE,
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
                return self
                    .publish_failed_and_ack(&job, &message.ack_id, err.to_string())
                    .await;
            }
            tracing::error!(
                job_id = %job.job_id,
                error = %err,
                "transient storage error while uploading thumbnail; leaving unacknowledged"
            );
            return false;
        }

        let output_filename = job
            .target_object_key
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or(THUMBNAIL_FILENAME)
            .to_owned();

        let ready_event = ConversionResultMessage::ready(
            &job,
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
                "failed to publish ready conversion result; leaving unacknowledged"
            );
            return false;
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
        self.ack_one(&message.ack_id).await
    }

    async fn publish_failed_and_ack(
        &self,
        job: &ConversionJobMessage,
        ack_id: &str,
        reason: String,
    ) -> bool {
        let failed_event = ConversionResultMessage::failed(job, reason);
        if let Err(err) = self
            .pubsub
            .publish_json(&self.results_topic, &failed_event)
            .await
        {
            tracing::error!(
                job_id = %job.job_id,
                error = %err,
                "failed to publish failed conversion result; leaving unacknowledged"
            );
            return false;
        }
        self.ack_one(ack_id).await
    }

    async fn ack_one(&self, ack_id: &str) -> bool {
        let ids = [ack_id.to_owned()];
        if let Err(err) = self.pubsub.acknowledge(&self.jobs_subscription, &ids).await {
            tracing::warn!(error = %err, "failed to acknowledge conversion job message");
            return false;
        }
        true
    }
}

fn validate_job(job: &ConversionJobMessage) -> Result<u32, String> {
    if job.target_type != TARGET_TYPE_THUMBNAIL_PNG {
        return Err(format!("unsupported targetType '{}'", job.target_type));
    }
    if job.source_bucket.trim().is_empty()
        || job.source_object_key.trim().is_empty()
        || job.target_bucket.trim().is_empty()
        || job.target_object_key.trim().is_empty()
    {
        return Err("source/target bucket and object keys must not be empty".to_owned());
    }
    if job.target_object_key.starts_with('/') || job.target_object_key.contains("..") {
        return Err("targetObjectKey contains disallowed path segments".to_owned());
    }
    let expected_prefix = format!(
        "{}/{}/{}/{}/",
        job.space_id, job.object_id, TARGET_TYPE_THUMBNAIL_PNG, job.job_id
    );
    if !job.target_object_key.starts_with(&expected_prefix) {
        return Err(format!(
            "targetObjectKey must start with immutable prefix '{expected_prefix}'"
        ));
    }

    match &job.params {
        Some(params) => {
            if !params.format.eq_ignore_ascii_case(THUMBNAIL_FORMAT_PNG) {
                return Err(format!("unsupported output format '{}'", params.format));
            }
            Ok(params.max_long_edge)
        }
        None => Ok(DEFAULT_MAX_LONG_EDGE),
    }
}

fn compute_backoff_duration(consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(5);
    let ms = INITIAL_BACKOFF_MS.saturating_mul(1u64 << shift);
    Duration::from_millis(ms.min(MAX_BACKOFF_MS))
}

async fn wait_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(duration) => false,
        changed = shutdown.changed() => {
            changed.is_err() || *shutdown.borrow()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use image::{ImageBuffer, ImageFormat, Rgb};
    use serde::Serialize;
    use tokio::sync::watch;

    use super::{ConversionWorker, compute_backoff_duration};
    use crate::protocol::{
        ConversionJobMessage, ConversionParams, ConversionResultMessage, TARGET_TYPE_THUMBNAIL_PNG,
    };
    use crate::pubsub::{PubSubClient, PubSubError, ReceivedPubSubMessage};
    use crate::storage::{StorageClient, StorageError};

    #[derive(Clone, Default)]
    struct MockStorage {
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        fail_download_transient: Arc<Mutex<bool>>,
        fail_upload_transient: Arc<Mutex<bool>>,
    }

    impl StorageClient for MockStorage {
        async fn download_object(
            &self,
            bucket: &str,
            object_key: &str,
        ) -> Result<Vec<u8>, StorageError> {
            if *self.fail_download_transient.lock().expect("lock") {
                return Err(StorageError::Transient("timeout".to_owned()));
            }
            self.objects
                .lock()
                .expect("lock")
                .get(&format!("{bucket}/{object_key}"))
                .cloned()
                .ok_or_else(|| StorageError::NotFound(object_key.to_owned()))
        }

        async fn upload_object(
            &self,
            bucket: &str,
            object_key: &str,
            _content_type: &str,
            data: Vec<u8>,
        ) -> Result<(), StorageError> {
            if *self.fail_upload_transient.lock().expect("lock") {
                return Err(StorageError::Transient("503".to_owned()));
            }
            self.objects
                .lock()
                .expect("lock")
                .insert(format!("{bucket}/{object_key}"), data);
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct MockPubSub {
        incoming: Arc<Mutex<Vec<ReceivedPubSubMessage>>>,
        published: Arc<Mutex<Vec<ConversionResultMessage>>>,
        acked: Arc<Mutex<Vec<String>>>,
        fail_pull: Arc<Mutex<bool>>,
        fail_publish: Arc<Mutex<bool>>,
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
            if *self.fail_publish.lock().expect("lock") {
                return Err(PubSubError("publish error".to_owned()));
            }
            let val = serde_json::to_value(payload).expect("serialize");
            let parsed: ConversionResultMessage =
                serde_json::from_value(val).expect("deserialize result");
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

    fn make_worker(
        storage: MockStorage,
        pubsub: MockPubSub,
    ) -> ConversionWorker<MockStorage, MockPubSub> {
        ConversionWorker {
            storage,
            pubsub,
            jobs_subscription: "cosm-conversion-jobs-worker".to_owned(),
            results_topic: "cosm-conversion-results".to_owned(),
            poll_interval: Duration::from_millis(50),
        }
    }

    #[tokio::test]
    async fn processes_valid_job_uploads_thumbnail_and_publishes_ready() {
        let storage = MockStorage::default();
        storage.objects.lock().expect("lock").insert(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png".to_owned(),
            sample_png(640, 480),
        );
        let pubsub = MockPubSub::default();
        let job = sample_job("job-ok", TARGET_TYPE_THUMBNAIL_PNG);
        pubsub
            .incoming
            .lock()
            .expect("lock")
            .push(ReceivedPubSubMessage {
                ack_id: "ack-ok".to_owned(),
                message_id: "m-1".to_owned(),
                data: Ok(serde_json::to_string(&job).expect("json")),
            });

        let worker = make_worker(storage.clone(), pubsub.clone());
        let acked = worker.poll_once().await.expect("poll");
        assert_eq!(acked, 1);

        let uploaded = storage
            .objects
            .lock()
            .expect("lock")
            .get("cosm-verified-local/space-1/obj-1/thumbnail_png/job-ok/thumbnail.png")
            .cloned()
            .expect("thumbnail should be uploaded");
        assert!(uploaded.starts_with(b"\x89PNG\r\n\x1a\n"));

        let results = pubsub.published.lock().expect("lock");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, "ready");
        assert_eq!(results[0].width, Some(320));
        assert_eq!(results[0].height, Some(240));
        assert_eq!(results[0].size_bytes, Some(uploaded.len() as u64));
        assert_eq!(results[0].output_filename.as_deref(), Some("thumbnail.png"));
        assert_eq!(*pubsub.acked.lock().expect("lock"), vec!["ack-ok"]);
    }

    #[tokio::test]
    async fn handles_permanent_failures_poison_messages_and_transient_retries() {
        let storage = MockStorage::default();
        storage.objects.lock().expect("lock").insert(
            "cosm-verified-local/space-1/obj-1/original/orig-1/photo.png".to_owned(),
            b"corrupt".to_vec(),
        );
        let pubsub = MockPubSub::default();

        let corrupt_job = sample_job("job-corrupt", TARGET_TYPE_THUMBNAIL_PNG);
        let bad_type_job = sample_job("job-badtype", "hls_720p");
        pubsub.incoming.lock().expect("lock").extend([
            ReceivedPubSubMessage {
                ack_id: "ack-poison".to_owned(),
                message_id: "m-poison".to_owned(),
                data: Ok("{broken".to_owned()),
            },
            ReceivedPubSubMessage {
                ack_id: "ack-corrupt".to_owned(),
                message_id: "m-corrupt".to_owned(),
                data: Ok(serde_json::to_string(&corrupt_job).expect("json")),
            },
            ReceivedPubSubMessage {
                ack_id: "ack-badtype".to_owned(),
                message_id: "m-badtype".to_owned(),
                data: Ok(serde_json::to_string(&bad_type_job).expect("json")),
            },
        ]);

        let worker = make_worker(storage.clone(), pubsub.clone());
        let acked = worker.poll_once().await.expect("poll");
        assert_eq!(acked, 3);
        let results = pubsub.published.lock().expect("lock").clone();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.status == "failed"));

        // Transient GCS error leaves message unacknowledged.
        *storage.fail_download_transient.lock().expect("lock") = true;
        pubsub
            .incoming
            .lock()
            .expect("lock")
            .push(ReceivedPubSubMessage {
                ack_id: "ack-transient".to_owned(),
                message_id: "m-transient".to_owned(),
                data: Ok(
                    serde_json::to_string(&sample_job("job-t", TARGET_TYPE_THUMBNAIL_PNG))
                        .expect("json"),
                ),
            });
        assert_eq!(worker.poll_once().await.expect("poll"), 0);
        assert!(
            !pubsub
                .acked
                .lock()
                .expect("lock")
                .contains(&"ack-transient".to_owned())
        );

        // Publish failure also leaves message unacknowledged.
        *storage.fail_download_transient.lock().expect("lock") = false;
        *pubsub.fail_publish.lock().expect("lock") = true;
        pubsub
            .incoming
            .lock()
            .expect("lock")
            .push(ReceivedPubSubMessage {
                ack_id: "ack-pubfail".to_owned(),
                message_id: "m-pubfail".to_owned(),
                data: Ok(
                    serde_json::to_string(&sample_job("job-p", TARGET_TYPE_THUMBNAIL_PNG))
                        .expect("json"),
                ),
            });
        assert_eq!(worker.poll_once().await.expect("poll"), 0);
        assert!(
            !pubsub
                .acked
                .lock()
                .expect("lock")
                .contains(&"ack-pubfail".to_owned())
        );
    }

    #[tokio::test]
    async fn backs_off_on_pull_errors_and_stops_immediately_on_shutdown() {
        let storage = MockStorage::default();
        let pubsub = MockPubSub::default();
        *pubsub.fail_pull.lock().expect("lock") = true;
        let worker = make_worker(storage, pubsub);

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
