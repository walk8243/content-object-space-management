use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use reqwest::{Client, StatusCode};

pub const MAX_SOURCE_OBJECT_BYTES: usize = 64 * 1024 * 1024;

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

pub trait StorageClient: Send + Sync {
    fn download_object(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> impl Future<Output = Result<Vec<u8>, StorageError>> + Send;

    fn upload_object(
        &self,
        bucket: &str,
        object_key: &str,
        content_type: &str,
        data: Vec<u8>,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;
}

#[derive(Clone)]
pub struct GcsHttpStorageClient {
    base_url: String,
    http: Client,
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
        } else if status == StatusCode::REQUEST_TIMEOUT
            || status == StatusCode::TOO_MANY_REQUESTS
            || status.is_server_error()
        {
            StorageError::Transient(detail)
        } else {
            StorageError::InvalidRequest(detail)
        }
    }
}

impl StorageClient for GcsHttpStorageClient {
    async fn download_object(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> Result<Vec<u8>, StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        let encoded_key = urlencoding::encode(object_key);
        let url = format!(
            "{}/storage/v1/b/{encoded_bucket}/o/{encoded_key}?alt=media",
            self.base_url
        );

        let mut response = self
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

        if let Some(len) = response.content_length()
            && len > MAX_SOURCE_OBJECT_BYTES as u64
        {
            return Err(StorageError::InvalidRequest(format!(
                "source object size {len} bytes exceeds maximum allowed {MAX_SOURCE_OBJECT_BYTES} bytes"
            )));
        }

        let initial_cap = response
            .content_length()
            .and_then(|len| usize::try_from(len).ok())
            .unwrap_or(0)
            .min(1024 * 1024);
        let mut buf = Vec::with_capacity(initial_cap);
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?
        {
            if buf.len().saturating_add(chunk.len()) > MAX_SOURCE_OBJECT_BYTES {
                return Err(StorageError::InvalidRequest(format!(
                    "source object exceeds maximum allowed {MAX_SOURCE_OBJECT_BYTES} bytes"
                )));
            }
            buf.extend_from_slice(&chunk);
        }

        Ok(buf)
    }

    async fn upload_object(
        &self,
        bucket: &str,
        object_key: &str,
        content_type: &str,
        data: Vec<u8>,
    ) -> Result<(), StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        let encoded_key = urlencoding::encode(object_key);
        let url = format!(
            "{}/upload/storage/v1/b/{encoded_bucket}/o?uploadType=media&name={encoded_key}",
            self.base_url
        );

        let response = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(data)
            .send()
            .await
            .map_err(|err| StorageError::Transient(err.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Self::classify_http_status(status, body));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path, Query, State};
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use tokio::net::TcpListener;

    use super::{GcsHttpStorageClient, StorageClient, StorageError};

    #[derive(Clone, Default)]
    struct MockGcsState {
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    }

    async fn handle_upload(
        State(state): State<MockGcsState>,
        Path(bucket): Path<String>,
        Query(params): Query<HashMap<String, String>>,
        body: Bytes,
    ) -> StatusCode {
        if bucket != "cosm-verified-local" {
            return StatusCode::NOT_FOUND;
        }
        let Some(name) = params.get("name") else {
            return StatusCode::BAD_REQUEST;
        };
        if params.get("uploadType").map(String::as_str) != Some("media") {
            return StatusCode::BAD_REQUEST;
        }
        state
            .objects
            .lock()
            .expect("lock")
            .insert(name.clone(), body.to_vec());
        StatusCode::OK
    }

    async fn handle_download(
        State(state): State<MockGcsState>,
        Path((bucket, key)): Path<(String, String)>,
    ) -> Result<Vec<u8>, StatusCode> {
        if bucket != "cosm-verified-local" {
            return Err(StatusCode::NOT_FOUND);
        }
        state
            .objects
            .lock()
            .expect("lock")
            .get(&key)
            .cloned()
            .ok_or(StatusCode::NOT_FOUND)
    }

    #[tokio::test]
    async fn uploads_downloads_and_classifies_not_found() {
        let state = MockGcsState::default();
        let app = Router::new()
            .route("/upload/storage/v1/b/{bucket}/o", post(handle_upload))
            .route("/storage/v1/b/{bucket}/o/{key}", get(handle_download))
            .with_state(state);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = GcsHttpStorageClient::new(format!("http://{addr}")).expect("client");
        let key = "space-1/obj-1/thumbnail_png/job-1/thumbnail.png";
        client
            .upload_object("cosm-verified-local", key, "image/png", b"pngdata".to_vec())
            .await
            .expect("upload should succeed");

        let downloaded = client
            .download_object("cosm-verified-local", key)
            .await
            .expect("download should succeed");
        assert_eq!(downloaded, b"pngdata");

        let missing = client
            .download_object("cosm-verified-local", "missing/file.png")
            .await;
        assert!(matches!(missing, Err(StorageError::NotFound(_))));

        assert!(matches!(
            GcsHttpStorageClient::classify_http_status(
                StatusCode::REQUEST_TIMEOUT,
                "timeout".to_owned()
            ),
            StorageError::Transient(_)
        ));
        assert!(matches!(
            GcsHttpStorageClient::classify_http_status(
                StatusCode::TOO_MANY_REQUESTS,
                "rate limit".to_owned()
            ),
            StorageError::Transient(_)
        ));

        server.abort();
    }
}
