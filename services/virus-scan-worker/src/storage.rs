use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;
use serde_json::json;

use crate::protocol::deserialize_optional_u64;

const MAX_REWRITE_ITERATIONS: usize = 1_000;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StoredObjectMetadata {
    pub content_type: Option<String>,
    pub size_bytes: Option<u64>,
    pub custom_metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    NotFound(String),
    InvalidRequest(String),
    Transient(String),
}

impl StorageError {
    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::NotFound(_) | Self::InvalidRequest(_))
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(msg) => write!(f, "storage object not found: {msg}"),
            Self::InvalidRequest(msg) => write!(f, "invalid storage request: {msg}"),
            Self::Transient(msg) => write!(f, "transient storage error: {msg}"),
        }
    }
}

impl Error for StorageError {}

pub trait ObjectChunkStream: Send {
    fn content_length(&self) -> Option<u64>;

    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>, StorageError>> + Send;
}

pub struct ReqwestChunkStream {
    response: Response,
    content_length: Option<u64>,
}

impl ObjectChunkStream for ReqwestChunkStream {
    fn content_length(&self) -> Option<u64> {
        self.content_length
    }

    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, StorageError> {
        self.response
            .chunk()
            .await
            .map(|opt| opt.map(|bytes| bytes.to_vec()))
            .map_err(|err| StorageError::Transient(err.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct VecChunkStream {
    content_length: Option<u64>,
    chunks: VecDeque<Result<Vec<u8>, StorageError>>,
}

impl VecChunkStream {
    pub fn from_bytes(bytes: &[u8], chunk_size: usize) -> Self {
        let step = chunk_size.max(1);
        let chunks = if bytes.is_empty() {
            VecDeque::new()
        } else {
            bytes.chunks(step).map(|slice| Ok(slice.to_vec())).collect()
        };
        Self {
            content_length: Some(bytes.len() as u64),
            chunks,
        }
    }

    pub fn from_results(
        content_length: Option<u64>,
        chunks: Vec<Result<Vec<u8>, StorageError>>,
    ) -> Self {
        Self {
            content_length,
            chunks: VecDeque::from(chunks),
        }
    }
}

impl ObjectChunkStream for VecChunkStream {
    fn content_length(&self) -> Option<u64> {
        self.content_length
    }

    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, StorageError> {
        match self.chunks.pop_front() {
            None => Ok(None),
            Some(Ok(chunk)) => Ok(Some(chunk)),
            Some(Err(err)) => Err(err),
        }
    }
}

pub trait StorageClient: Send + Sync {
    type Stream: ObjectChunkStream;

    fn get_object_metadata(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> impl Future<Output = Result<Option<StoredObjectMetadata>, StorageError>> + Send;

    fn open_object_stream(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> impl Future<Output = Result<Self::Stream, StorageError>> + Send;

    fn rewrite_object(
        &self,
        src_bucket: &str,
        src_object_key: &str,
        dst_bucket: &str,
        dst_object_key: &str,
        content_type: &str,
        custom_metadata: &BTreeMap<String, String>,
    ) -> impl Future<Output = Result<StoredObjectMetadata, StorageError>> + Send;

    fn delete_object(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;
}

#[derive(Clone)]
pub struct GcsHttpStorageClient {
    base_url: String,
    http: Client,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsObjectMetadataResponse {
    #[serde(default)]
    content_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    size: Option<u64>,
    #[serde(default)]
    metadata: Option<BTreeMap<String, String>>,
}

impl GcsObjectMetadataResponse {
    fn into_stored(self) -> StoredObjectMetadata {
        StoredObjectMetadata {
            content_type: self.content_type.filter(|s| !s.trim().is_empty()),
            size_bytes: self.size,
            custom_metadata: self.metadata.unwrap_or_default(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsRewriteResponse {
    #[serde(default)]
    done: bool,
    #[serde(default)]
    rewrite_token: Option<String>,
    #[serde(default)]
    resource: Option<GcsObjectMetadataResponse>,
}

impl GcsHttpStorageClient {
    pub fn new(base_url: impl Into<String>) -> Result<Self, reqwest::Error> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .build()?;
        Ok(Self {
            base_url: base_url.into(),
            http,
        })
    }

    fn classify_http_status(status: StatusCode, body: String) -> StorageError {
        let detail = if body.is_empty() {
            status.to_string()
        } else {
            format!("{status}: {body}")
        };
        if status == StatusCode::NOT_FOUND {
            StorageError::NotFound(detail)
        } else if matches!(
            status,
            StatusCode::UNAUTHORIZED
                | StatusCode::FORBIDDEN
                | StatusCode::REQUEST_TIMEOUT
                | StatusCode::CONFLICT
                | StatusCode::GONE
                | StatusCode::PRECONDITION_FAILED
                | StatusCode::TOO_MANY_REQUESTS
        ) || status.is_server_error()
        {
            StorageError::Transient(detail)
        } else {
            StorageError::InvalidRequest(detail)
        }
    }

    async fn patch_object_metadata(
        &self,
        bucket: &str,
        object_key: &str,
        content_type: &str,
        custom_metadata: &BTreeMap<String, String>,
    ) -> Result<StoredObjectMetadata, StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        let encoded_key = urlencoding::encode(object_key);
        let url = format!(
            "{}/storage/v1/b/{encoded_bucket}/o/{encoded_key}",
            self.base_url
        );

        let response = self
            .http
            .patch(&url)
            .json(&json!({
                "contentType": content_type,
                "metadata": custom_metadata,
            }))
            .send()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Self::classify_http_status(status, body));
        }

        let body = response
            .text()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;
        let parsed: GcsObjectMetadataResponse = serde_json::from_str(&body).map_err(|err| {
            StorageError::Transient(format!("failed to parse patched metadata JSON: {err}"))
        })?;
        Ok(parsed.into_stored())
    }
}

fn has_expected_metadata(
    meta: &StoredObjectMetadata,
    expected_content_type: &str,
    expected_custom: &BTreeMap<String, String>,
) -> bool {
    let ct_matches = meta
        .content_type
        .as_deref()
        .is_some_and(|ct| ct.eq_ignore_ascii_case(expected_content_type));
    if !ct_matches {
        return false;
    }
    expected_custom
        .iter()
        .all(|(k, v)| meta.custom_metadata.get(k) == Some(v))
}

impl StorageClient for GcsHttpStorageClient {
    type Stream = ReqwestChunkStream;

    async fn get_object_metadata(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> Result<Option<StoredObjectMetadata>, StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        let encoded_key = urlencoding::encode(object_key);
        let url = format!(
            "{}/storage/v1/b/{encoded_bucket}/o/{encoded_key}",
            self.base_url
        );

        let response = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;

        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Self::classify_http_status(status, body));
        }

        let body = response
            .text()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;
        let parsed: GcsObjectMetadataResponse = serde_json::from_str(&body).map_err(|err| {
            StorageError::Transient(format!("failed to parse object metadata JSON: {err}"))
        })?;

        Ok(Some(parsed.into_stored()))
    }

    async fn open_object_stream(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> Result<Self::Stream, StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        let encoded_key = urlencoding::encode(object_key);
        let url = format!(
            "{}/storage/v1/b/{encoded_bucket}/o/{encoded_key}?alt=media",
            self.base_url
        );

        let response = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Self::classify_http_status(status, body));
        }

        let content_length = response.content_length();
        Ok(ReqwestChunkStream {
            response,
            content_length,
        })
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
        let enc_src_bucket = urlencoding::encode(src_bucket);
        let enc_src_key = urlencoding::encode(src_object_key);
        let enc_dst_bucket = urlencoding::encode(dst_bucket);
        let enc_dst_key = urlencoding::encode(dst_object_key);

        let base_rewrite_url = format!(
            "{}/storage/v1/b/{enc_src_bucket}/o/{enc_src_key}/rewriteTo/b/{enc_dst_bucket}/o/{enc_dst_key}",
            self.base_url
        );

        let request_body = json!({
            "contentType": content_type,
            "metadata": custom_metadata,
        });

        let mut rewrite_token: Option<String> = None;
        for _ in 0..MAX_REWRITE_ITERATIONS {
            let url = match &rewrite_token {
                Some(tok) => {
                    format!(
                        "{base_rewrite_url}?rewriteToken={}",
                        urlencoding::encode(tok)
                    )
                }
                None => base_rewrite_url.clone(),
            };

            let response = self
                .http
                .post(&url)
                .json(&request_body)
                .send()
                .await
                .map_err(|err| StorageError::Transient(err.to_string()))?;

            let status = response.status();
            if !status.is_success() {
                let body = response.text().await.unwrap_or_default();
                return Err(Self::classify_http_status(status, body));
            }

            let body = response
                .text()
                .await
                .map_err(|err| StorageError::Transient(err.to_string()))?;
            let parsed: GcsRewriteResponse = serde_json::from_str(&body).map_err(|err| {
                StorageError::Transient(format!("failed to parse rewriteTo JSON: {err}"))
            })?;

            if parsed.done {
                let stored = parsed
                    .resource
                    .map(GcsObjectMetadataResponse::into_stored)
                    .unwrap_or_default();
                if has_expected_metadata(&stored, content_type, custom_metadata) {
                    return Ok(stored);
                }
                // ADR 0003 §4.2 fallback: guarantee custom metadata on emulators (e.g. fake-gcs-server)
                // that copy source metadata without merging rewriteTo body metadata.
                return self
                    .patch_object_metadata(
                        dst_bucket,
                        dst_object_key,
                        content_type,
                        custom_metadata,
                    )
                    .await;
            }

            let next_token = parsed
                .rewrite_token
                .filter(|tok| !tok.trim().is_empty())
                .ok_or_else(|| {
                    StorageError::Transient(
                        "rewriteTo returned done=false without rewriteToken".to_owned(),
                    )
                })?;
            rewrite_token = Some(next_token);
        }

        Err(StorageError::Transient(format!(
            "rewriteTo exceeded {MAX_REWRITE_ITERATIONS} continuation iterations"
        )))
    }

    async fn delete_object(&self, bucket: &str, object_key: &str) -> Result<(), StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        let encoded_key = urlencoding::encode(object_key);
        let url = format!(
            "{}/storage/v1/b/{encoded_bucket}/o/{encoded_key}",
            self.base_url
        );

        let response = self
            .http
            .delete(&url)
            .send()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;

        let status = response.status();
        // Idempotent delete: 404 Not Found means the object is already gone.
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }

        let body = response.text().await.unwrap_or_default();
        Err(Self::classify_http_status(status, body))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::extract::{Path, Query, State};
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::{GcsHttpStorageClient, ObjectChunkStream, StorageClient, StorageError};

    #[derive(Clone)]
    struct StoredMockObject {
        content_type: String,
        metadata: BTreeMap<String, String>,
        data: Vec<u8>,
    }

    #[derive(Clone, Default)]
    struct MockGcsState {
        objects: Arc<Mutex<HashMap<(String, String), StoredMockObject>>>,
        omit_rewrite_metadata: Arc<Mutex<bool>>,
        require_two_rewrite_steps: Arc<Mutex<bool>>,
        rewrite_calls: Arc<Mutex<usize>>,
        patch_calls: Arc<Mutex<usize>>,
    }

    async fn handle_get(
        State(state): State<MockGcsState>,
        Path((bucket, key)): Path<(String, String)>,
        Query(params): Query<HashMap<String, String>>,
    ) -> Response {
        let Some(obj) = state
            .objects
            .lock()
            .expect("lock")
            .get(&(bucket, key.clone()))
            .cloned()
        else {
            return StatusCode::NOT_FOUND.into_response();
        };

        if params.get("alt").map(String::as_str) == Some("media") {
            return (StatusCode::OK, obj.data).into_response();
        }

        axum::Json(json!({
            "name": key,
            "contentType": obj.content_type,
            "size": obj.data.len().to_string(),
            "metadata": obj.metadata,
        }))
        .into_response()
    }

    async fn handle_patch(
        State(state): State<MockGcsState>,
        Path((bucket, key)): Path<(String, String)>,
        axum::Json(body): axum::Json<Value>,
    ) -> Response {
        *state.patch_calls.lock().expect("lock") += 1;
        let mut objects = state.objects.lock().expect("lock");
        let Some(obj) = objects.get_mut(&(bucket, key.clone())) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if let Some(ct) = body.get("contentType").and_then(Value::as_str) {
            obj.content_type = ct.to_owned();
        }
        if let Some(meta) = body.get("metadata").and_then(Value::as_object) {
            for (k, v) in meta {
                if let Some(s) = v.as_str() {
                    obj.metadata.insert(k.clone(), s.to_owned());
                }
            }
        }
        axum::Json(json!({
            "name": key,
            "contentType": obj.content_type,
            "size": obj.data.len().to_string(),
            "metadata": obj.metadata,
        }))
        .into_response()
    }

    async fn handle_delete(
        State(state): State<MockGcsState>,
        Path((bucket, key)): Path<(String, String)>,
    ) -> StatusCode {
        if state
            .objects
            .lock()
            .expect("lock")
            .remove(&(bucket, key))
            .is_some()
        {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::NOT_FOUND
        }
    }

    async fn handle_rewrite(
        State(state): State<MockGcsState>,
        Path((src_bucket, src_key, dst_bucket, dst_key)): Path<(String, String, String, String)>,
        Query(params): Query<HashMap<String, String>>,
        axum::Json(body): axum::Json<Value>,
    ) -> Response {
        *state.rewrite_calls.lock().expect("lock") += 1;
        let src_obj = {
            let objects = state.objects.lock().expect("lock");
            let Some(obj) = objects.get(&(src_bucket, src_key)).cloned() else {
                return StatusCode::NOT_FOUND.into_response();
            };
            obj
        };

        let need_two = *state.require_two_rewrite_steps.lock().expect("lock");
        if need_two && params.get("rewriteToken").map(String::as_str) != Some("tok-2") {
            return axum::Json(json!({
                "done": false,
                "rewriteToken": "tok-2",
            }))
            .into_response();
        }

        let omit_meta = *state.omit_rewrite_metadata.lock().expect("lock");
        let mut new_meta = src_obj.metadata.clone();
        let mut new_ct = src_obj.content_type.clone();
        if !omit_meta {
            if let Some(ct) = body.get("contentType").and_then(Value::as_str) {
                new_ct = ct.to_owned();
            }
            if let Some(meta) = body.get("metadata").and_then(Value::as_object) {
                new_meta.clear();
                for (k, v) in meta {
                    if let Some(s) = v.as_str() {
                        new_meta.insert(k.clone(), s.to_owned());
                    }
                }
            }
        }

        let dst_obj = StoredMockObject {
            content_type: new_ct.clone(),
            metadata: new_meta.clone(),
            data: src_obj.data.clone(),
        };
        state
            .objects
            .lock()
            .expect("lock")
            .insert((dst_bucket, dst_key.clone()), dst_obj);

        axum::Json(json!({
            "done": true,
            "resource": {
                "name": dst_key,
                "contentType": new_ct,
                "size": src_obj.data.len().to_string(),
                "metadata": new_meta,
            }
        }))
        .into_response()
    }

    #[tokio::test]
    async fn streams_chunks_rewrites_with_token_and_patch_fallback_and_deletes_idempotently() {
        let state = MockGcsState::default();
        let key = "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png";
        state.objects.lock().expect("lock").insert(
            ("cosm-quarantine-local".to_owned(), key.to_owned()),
            StoredMockObject {
                content_type: "image/png".to_owned(),
                metadata: BTreeMap::new(),
                data: b"\x89PNG\r\n\x1a\npayload".to_vec(),
            },
        );
        *state.require_two_rewrite_steps.lock().expect("lock") = true;
        *state.omit_rewrite_metadata.lock().expect("lock") = true;

        let app = Router::new()
            .route(
                "/storage/v1/b/{bucket}/o/{key}",
                get(handle_get).patch(handle_patch).delete(handle_delete),
            )
            .route(
                "/storage/v1/b/{src_bucket}/o/{src_key}/rewriteTo/b/{dst_bucket}/o/{dst_key}",
                post(handle_rewrite),
            )
            .with_state(state.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = GcsHttpStorageClient::new(format!("http://{addr}")).expect("client");

        let mut stream = client
            .open_object_stream("cosm-quarantine-local", key)
            .await
            .expect("open stream");
        assert_eq!(stream.content_length(), Some(15));
        let mut collected = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            collected.extend_from_slice(&chunk);
        }
        assert_eq!(collected, b"\x89PNG\r\n\x1a\npayload");

        let mut custom = BTreeMap::new();
        custom.insert(
            "cosmJobId".to_owned(),
            "22222222-2222-2222-2222-222222222222".to_owned(),
        );
        custom.insert("cosmScanStatus".to_owned(), "clean".to_owned());

        let rewritten = client
            .rewrite_object(
                "cosm-quarantine-local",
                key,
                "cosm-verified-local",
                key,
                "image/png",
                &custom,
            )
            .await
            .expect("rewrite");
        assert_eq!(*state.rewrite_calls.lock().expect("lock"), 2);
        assert_eq!(*state.patch_calls.lock().expect("lock"), 1);
        assert_eq!(rewritten.custom_metadata, custom);

        let verified_meta = client
            .get_object_metadata("cosm-verified-local", key)
            .await
            .expect("get verified meta")
            .expect("exists");
        assert_eq!(verified_meta.custom_metadata, custom);

        client
            .delete_object("cosm-quarantine-local", key)
            .await
            .expect("first delete");
        client
            .delete_object("cosm-quarantine-local", key)
            .await
            .expect("second idempotent delete");

        assert!(matches!(
            GcsHttpStorageClient::classify_http_status(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable".to_owned()
            ),
            StorageError::Transient(_)
        ));
        for transient_status in [
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::CONFLICT,
            StatusCode::GONE,
            StatusCode::PRECONDITION_FAILED,
        ] {
            assert!(
                matches!(
                    GcsHttpStorageClient::classify_http_status(
                        transient_status,
                        "retryable".to_owned()
                    ),
                    StorageError::Transient(_)
                ),
                "expected {transient_status} to be classified as Transient"
            );
        }

        server.abort();
    }
}
