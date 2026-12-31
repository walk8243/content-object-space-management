use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceivedPubSubMessage {
    pub ack_id: String,
    pub message_id: String,
    pub delivery_attempt: Option<u32>,
    pub attributes: HashMap<String, String>,
    /// Decoded UTF-8 payload, or an error string when Base64 / UTF-8 decoding failed
    /// so the worker can Nack malformed poison messages toward the Dead Letter Topic.
    pub data: Result<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubSubError(pub String);

impl fmt::Display for PubSubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Error for PubSubError {}

pub trait PubSubClient: Send + Sync {
    fn pull(
        &self,
        subscription: &str,
        max_messages: u32,
    ) -> impl Future<Output = Result<Vec<ReceivedPubSubMessage>, PubSubError>> + Send;

    fn publish_json<T: Serialize + Sync>(
        &self,
        topic: &str,
        payload: &T,
    ) -> impl Future<Output = Result<(), PubSubError>> + Send;

    fn acknowledge(
        &self,
        subscription: &str,
        ack_ids: &[String],
    ) -> impl Future<Output = Result<(), PubSubError>> + Send;

    fn modify_ack_deadline(
        &self,
        subscription: &str,
        ack_ids: &[String],
        ack_deadline_seconds: u32,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), PubSubError>> + Send;
}

#[derive(Clone)]
pub struct GcpHttpPubSubClient {
    base_url: String,
    project_id: String,
    http: Client,
}

impl GcpHttpPubSubClient {
    pub fn new(
        base_url: impl Into<String>,
        project_id: impl Into<String>,
    ) -> Result<Self, reqwest::Error> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self {
            base_url: base_url.into(),
            project_id: project_id.into(),
            http,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PullResponse {
    #[serde(default)]
    received_messages: Vec<PullEntry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PullEntry {
    #[serde(default)]
    ack_id: String,
    #[serde(default)]
    delivery_attempt: Option<u32>,
    #[serde(default)]
    message: PullMessage,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PullMessage {
    #[serde(default)]
    message_id: String,
    #[serde(default)]
    data: String,
    #[serde(default)]
    attributes: Option<HashMap<String, String>>,
}

impl PubSubClient for GcpHttpPubSubClient {
    async fn pull(
        &self,
        subscription: &str,
        max_messages: u32,
    ) -> Result<Vec<ReceivedPubSubMessage>, PubSubError> {
        let project = urlencoding::encode(&self.project_id);
        let sub = urlencoding::encode(subscription);
        let url = format!(
            "{}/v1/projects/{project}/subscriptions/{sub}:pull",
            self.base_url
        );

        let response = self
            .http
            .post(&url)
            .json(&json!({
                "maxMessages": max_messages,
                "returnImmediately": true,
            }))
            .send()
            .await
            .map_err(|err| PubSubError(format!("pull request failed: {err}")))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(PubSubError(format!("pull returned HTTP {status}: {body}")));
        }

        let body = response
            .text()
            .await
            .map_err(|err| PubSubError(format!("failed to read pull response: {err}")))?;

        if body.trim().is_empty() {
            return Ok(Vec::new());
        }

        let parsed: PullResponse = serde_json::from_str(&body)
            .map_err(|err| PubSubError(format!("failed to parse pull JSON: {err}")))?;

        let mut messages = Vec::with_capacity(parsed.received_messages.len());
        for entry in parsed.received_messages {
            if entry.ack_id.trim().is_empty() {
                continue;
            }
            let decoded = if entry.message.data.is_empty() {
                Ok(String::new())
            } else {
                STANDARD
                    .decode(&entry.message.data)
                    .map_err(|err| format!("invalid base64 payload: {err}"))
                    .and_then(|bytes| {
                        String::from_utf8(bytes)
                            .map_err(|err| format!("invalid UTF-8 payload: {err}"))
                    })
            };
            messages.push(ReceivedPubSubMessage {
                ack_id: entry.ack_id,
                message_id: entry.message.message_id,
                delivery_attempt: entry.delivery_attempt.filter(|&attempt| attempt > 0),
                attributes: entry.message.attributes.unwrap_or_default(),
                data: decoded,
            });
        }
        Ok(messages)
    }

    async fn publish_json<T: Serialize + Sync>(
        &self,
        topic: &str,
        payload: &T,
    ) -> Result<(), PubSubError> {
        let project = urlencoding::encode(&self.project_id);
        let enc_topic = urlencoding::encode(topic);
        let url = format!(
            "{}/v1/projects/{project}/topics/{enc_topic}:publish",
            self.base_url
        );

        let json_bytes = serde_json::to_vec(payload)
            .map_err(|err| PubSubError(format!("failed to serialize publish payload: {err}")))?;
        let encoded = STANDARD.encode(json_bytes);

        let response = self
            .http
            .post(&url)
            .json(&json!({
                "messages": [{ "data": encoded }],
            }))
            .send()
            .await
            .map_err(|err| PubSubError(format!("publish request failed: {err}")))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(PubSubError(format!(
                "publish returned HTTP {status}: {body}"
            )));
        }

        Ok(())
    }

    async fn acknowledge(&self, subscription: &str, ack_ids: &[String]) -> Result<(), PubSubError> {
        if ack_ids.is_empty() {
            return Ok(());
        }
        let project = urlencoding::encode(&self.project_id);
        let sub = urlencoding::encode(subscription);
        let url = format!(
            "{}/v1/projects/{project}/subscriptions/{sub}:acknowledge",
            self.base_url
        );

        let response = self
            .http
            .post(&url)
            .json(&json!({ "ackIds": ack_ids }))
            .send()
            .await
            .map_err(|err| PubSubError(format!("acknowledge request failed: {err}")))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(PubSubError(format!(
                "acknowledge returned HTTP {status}: {body}"
            )));
        }

        Ok(())
    }

    async fn modify_ack_deadline(
        &self,
        subscription: &str,
        ack_ids: &[String],
        ack_deadline_seconds: u32,
        timeout: Duration,
    ) -> Result<(), PubSubError> {
        if ack_ids.is_empty() {
            return Ok(());
        }
        let project = urlencoding::encode(&self.project_id);
        let sub = urlencoding::encode(subscription);
        let url = format!(
            "{}/v1/projects/{project}/subscriptions/{sub}:modifyAckDeadline",
            self.base_url
        );

        let response = self
            .http
            .post(&url)
            // Override client-wide 20s timeout so lease renewals and shutdown Nacks stay bounded.
            .timeout(timeout)
            .json(&json!({
                "ackIds": ack_ids,
                "ackDeadlineSeconds": ack_deadline_seconds,
            }))
            .send()
            .await
            .map_err(|err| PubSubError(format!("modifyAckDeadline request failed: {err}")))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(PubSubError(format!(
                "modifyAckDeadline returned HTTP {status}: {body}"
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::{Json, Router};
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::{GcpHttpPubSubClient, PubSubClient};

    #[derive(Clone, Default)]
    struct MockPubSubState {
        published: Arc<Mutex<Vec<Value>>>,
        acked: Arc<Mutex<Vec<String>>>,
        modified_deadlines: Arc<Mutex<Vec<Value>>>,
        modify_delay: Arc<Mutex<Option<Duration>>>,
        last_pull: Arc<Mutex<Option<Value>>>,
    }

    async fn handle_pull(
        State(state): State<MockPubSubState>,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        *state.last_pull.lock().expect("lock") = Some(body);
        let valid_b64 = STANDARD.encode(r#"{"jobId":"j1"}"#);
        Json(json!({
            "receivedMessages": [
                {
                    "ackId": "ack-1",
                    "deliveryAttempt": 2,
                    "message": {
                        "messageId": "m-1",
                        "data": valid_b64,
                        "attributes": { "jobId": "j1", "eventType": "conversion.requested" }
                    }
                },
                {
                    "ackId": "ack-2",
                    "deliveryAttempt": 0,
                    "message": {
                        "messageId": "m-2",
                        "data": "!!!not-base64!!!",
                        "attributes": null
                    }
                }
            ]
        }))
    }

    async fn handle_publish(
        State(state): State<MockPubSubState>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        state.published.lock().expect("lock").push(body);
        StatusCode::OK
    }

    async fn handle_ack(
        State(state): State<MockPubSubState>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        if let Some(arr) = body.get("ackIds").and_then(Value::as_array) {
            let mut acked = state.acked.lock().expect("lock");
            for v in arr {
                if let Some(s) = v.as_str() {
                    acked.push(s.to_owned());
                }
            }
        }
        StatusCode::OK
    }

    async fn handle_modify_ack_deadline(
        State(state): State<MockPubSubState>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        let delay = *state.modify_delay.lock().expect("lock");
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
        state.modified_deadlines.lock().expect("lock").push(body);
        StatusCode::OK
    }

    #[tokio::test]
    async fn pulls_publishes_acknowledges_and_modifies_deadline_via_rest() {
        let state = MockPubSubState::default();
        let app = Router::new()
            .route(
                "/v1/projects/cosm-local/subscriptions/jobs-sub:pull",
                post(handle_pull),
            )
            .route(
                "/v1/projects/cosm-local/topics/results-topic:publish",
                post(handle_publish),
            )
            .route(
                "/v1/projects/cosm-local/subscriptions/jobs-sub:acknowledge",
                post(handle_ack),
            )
            .route(
                "/v1/projects/cosm-local/subscriptions/jobs-sub:modifyAckDeadline",
                post(handle_modify_ack_deadline),
            )
            .with_state(state.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client =
            GcpHttpPubSubClient::new(format!("http://{addr}"), "cosm-local").expect("client");

        let pulled = client.pull("jobs-sub", 3).await.expect("pull");
        assert_eq!(pulled.len(), 2);
        assert_eq!(pulled[0].data.as_deref(), Ok(r#"{"jobId":"j1"}"#));
        assert_eq!(pulled[0].delivery_attempt, Some(2));
        assert_eq!(
            pulled[0].attributes.get("jobId").map(String::as_str),
            Some("j1")
        );
        assert!(pulled[1].data.is_err());
        assert_eq!(pulled[1].delivery_attempt, None);
        assert!(pulled[1].attributes.is_empty());

        let pull_req = state
            .last_pull
            .lock()
            .expect("lock")
            .clone()
            .expect("pull req");
        assert_eq!(pull_req["maxMessages"], 3);
        assert_eq!(pull_req["returnImmediately"], true);

        client
            .modify_ack_deadline(
                "jobs-sub",
                &["ack-1".to_owned()],
                60,
                Duration::from_secs(5),
            )
            .await
            .expect("extend lease");
        client
            .modify_ack_deadline("jobs-sub", &["ack-2".to_owned()], 0, Duration::from_secs(5))
            .await
            .expect("explicit nack");
        let modified = state.modified_deadlines.lock().expect("lock").clone();
        assert_eq!(
            modified,
            vec![
                json!({ "ackIds": ["ack-1"], "ackDeadlineSeconds": 60 }),
                json!({ "ackIds": ["ack-2"], "ackDeadlineSeconds": 0 }),
            ]
        );

        // Verify per-request timeout overrides the client default 20s timeout.
        *state.modify_delay.lock().expect("lock") = Some(Duration::from_millis(250));
        let started = Instant::now();
        let timeout_err = client
            .modify_ack_deadline(
                "jobs-sub",
                &["ack-1".to_owned()],
                60,
                Duration::from_millis(40),
            )
            .await;
        assert!(timeout_err.is_err(), "expected per-request timeout error");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "per-request timeout did not trigger promptly"
        );
        *state.modify_delay.lock().expect("lock") = None;

        client
            .publish_json("results-topic", &json!({ "status": "ready" }))
            .await
            .expect("publish");
        let published = state.published.lock().expect("lock").clone();
        assert_eq!(published.len(), 1);
        let b64 = published[0]["messages"][0]["data"].as_str().expect("b64");
        let decoded = String::from_utf8(STANDARD.decode(b64).expect("decode")).expect("utf8");
        assert_eq!(decoded, r#"{"status":"ready"}"#);

        client
            .acknowledge("jobs-sub", &["ack-1".to_owned(), "ack-2".to_owned()])
            .await
            .expect("ack");
        assert_eq!(
            *state.acked.lock().expect("lock"),
            vec!["ack-1".to_owned(), "ack-2".to_owned()]
        );

        server.abort();
    }
}
