use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use reqwest::{Client, StatusCode};
use serde::{Deserialize, Deserializer};
use serde_json::json;

pub const MAX_SOURCE_OBJECT_BYTES: usize = 64 * 1024 * 1024;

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

pub trait StorageClient: Send + Sync {
    fn get_object_metadata(
        &self,
        bucket: &str,
        object_key: &str,
    ) -> impl Future<Output = Result<Option<StoredObjectMetadata>, StorageError>> + Send;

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
        custom_metadata: &BTreeMap<String, String>,
        data: Vec<u8>,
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

/// Cloud Storage JSON API v1 encodes object `size` as a JSON string (e.g. `"12345"`),
/// while some mocks may emit a JSON integer or `null`.
fn deserialize_optional_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrU64 {
        Num(u64),
        Str(String),
    }

    let opt = Option::<StringOrU64>::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(StringOrU64::Num(n)) => Ok(Some(n)),
        Some(StringOrU64::Str(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                trimmed
                    .parse::<u64>()
                    .map(Some)
                    .map_err(serde::de::Error::custom)
            }
        }
    }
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

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

fn pick_multipart_boundary(metadata_json: &[u8], payload: &[u8]) -> String {
    let mut counter: u64 = 0;
    loop {
        let candidate = format!("cosm_gcs_multipart_boundary_{counter}");
        let bytes = candidate.as_bytes();
        if !contains_bytes(metadata_json, bytes) && !contains_bytes(payload, bytes) {
            return candidate;
        }
        counter += 1;
    }
}

fn build_multipart_related_body(
    metadata_json: &[u8],
    content_type: &str,
    data: &[u8],
) -> (String, Vec<u8>) {
    let boundary = pick_multipart_boundary(metadata_json, data);
    let estimated_len = metadata_json.len() + data.len() + content_type.len() + 192;
    let mut body = Vec::with_capacity(estimated_len);

    body.extend_from_slice(b"--");
    body.extend_from_slice(boundary.as_bytes());
    body.extend_from_slice(b"\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n");
    body.extend_from_slice(metadata_json);
    body.extend_from_slice(b"\r\n--");
    body.extend_from_slice(boundary.as_bytes());
    body.extend_from_slice(b"\r\nContent-Type: ");
    body.extend_from_slice(content_type.as_bytes());
    body.extend_from_slice(b"\r\n\r\n");
    body.extend_from_slice(data);
    body.extend_from_slice(b"\r\n--");
    body.extend_from_slice(boundary.as_bytes());
    body.extend_from_slice(b"--\r\n");

    let header_value = format!("multipart/related; boundary={boundary}");
    (header_value, body)
}

impl StorageClient for GcsHttpStorageClient {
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

        Ok(Some(StoredObjectMetadata {
            content_type: parsed.content_type.filter(|s| !s.trim().is_empty()),
            size_bytes: parsed.size,
            custom_metadata: parsed.metadata.unwrap_or_default(),
        }))
    }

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
        custom_metadata: &BTreeMap<String, String>,
        data: Vec<u8>,
    ) -> Result<(), StorageError> {
        let encoded_bucket = urlencoding::encode(bucket);
        // Use uploadType=multipart instead of resumable to avoid redirect host mismatch with fake-gcs-server.
        let url = format!(
            "{}/upload/storage/v1/b/{encoded_bucket}/o?uploadType=multipart",
            self.base_url
        );

        let metadata_json = serde_json::to_vec(&json!({
            "name": object_key,
            "contentType": content_type,
            "metadata": custom_metadata,
        }))
        .map_err(|err| {
            StorageError::InvalidRequest(format!("failed to serialize metadata: {err}"))
        })?;

        let (multipart_content_type, body) =
            build_multipart_related_body(&metadata_json, content_type, &data);

        let response = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, multipart_content_type)
            .body(body)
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
    use std::collections::{BTreeMap, HashMap};
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path, Query, State};
    use axum::http::{HeaderMap, StatusCode, header};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::{
        GcsHttpStorageClient, GcsObjectMetadataResponse, StorageClient, StorageError,
        pick_multipart_boundary,
    };

    #[derive(Clone)]
    struct StoredMockObject {
        content_type: String,
        metadata: BTreeMap<String, String>,
        data: Vec<u8>,
    }

    #[derive(Clone, Default)]
    struct MockGcsState {
        objects: Arc<Mutex<HashMap<String, StoredMockObject>>>,
    }

    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        haystack.windows(needle.len()).position(|w| w == needle)
    }

    fn parse_multipart_related(
        content_type: &str,
        body: &[u8],
    ) -> Result<(Value, String, Vec<u8>), StatusCode> {
        let boundary = content_type
            .split(';')
            .map(str::trim)
            .find_map(|part| part.strip_prefix("boundary="))
            .ok_or(StatusCode::BAD_REQUEST)?;
        let delim = format!("--{boundary}");
        let end_delim = format!("--{boundary}--");

        let first_start = find_subslice(body, delim.as_bytes()).ok_or(StatusCode::BAD_REQUEST)?;
        let after_first = &body[first_start + delim.len()..];
        let after_first = after_first
            .strip_prefix(b"\r\n")
            .ok_or(StatusCode::BAD_REQUEST)?;
        let part1_hdr_end =
            find_subslice(after_first, b"\r\n\r\n").ok_or(StatusCode::BAD_REQUEST)?;
        let part1_body_start = &after_first[part1_hdr_end + 4..];

        let second_marker = format!("\r\n{delim}\r\n");
        let second_pos = find_subslice(part1_body_start, second_marker.as_bytes())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let part1_json: Value = serde_json::from_slice(&part1_body_start[..second_pos])
            .map_err(|_| StatusCode::BAD_REQUEST)?;

        let part2 = &part1_body_start[second_pos + second_marker.len()..];
        let part2_hdr_end = find_subslice(part2, b"\r\n\r\n").ok_or(StatusCode::BAD_REQUEST)?;
        let part2_headers =
            std::str::from_utf8(&part2[..part2_hdr_end]).map_err(|_| StatusCode::BAD_REQUEST)?;
        let media_ct = part2_headers
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-type")
                    .then(|| v.trim().to_owned())
            })
            .ok_or(StatusCode::BAD_REQUEST)?;

        let part2_body_start = &part2[part2_hdr_end + 4..];
        let closing_marker = format!("\r\n{end_delim}");
        let end_pos = find_subslice(part2_body_start, closing_marker.as_bytes())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let media_bytes = part2_body_start[..end_pos].to_vec();
        Ok((part1_json, media_ct, media_bytes))
    }

    async fn handle_upload(
        State(state): State<MockGcsState>,
        Path(bucket): Path<String>,
        Query(params): Query<HashMap<String, String>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        if bucket != "cosm-verified-local" {
            return StatusCode::NOT_FOUND;
        }
        if params.get("uploadType").map(String::as_str) != Some("multipart") {
            return StatusCode::BAD_REQUEST;
        }
        let Some(ct) = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
        else {
            return StatusCode::BAD_REQUEST;
        };

        let Ok((meta_json, media_ct, media_bytes)) = parse_multipart_related(ct, &body) else {
            return StatusCode::BAD_REQUEST;
        };
        let Some(name) = meta_json.get("name").and_then(Value::as_str) else {
            return StatusCode::BAD_REQUEST;
        };

        // Match fake-gcs-server's map[string]string requirement strictly.
        let mut custom = BTreeMap::new();
        if let Some(obj) = meta_json.get("metadata").and_then(Value::as_object) {
            for (k, v) in obj {
                let Some(s) = v.as_str() else {
                    return StatusCode::BAD_REQUEST;
                };
                custom.insert(k.clone(), s.to_owned());
            }
        }

        state.objects.lock().expect("lock").insert(
            name.to_owned(),
            StoredMockObject {
                content_type: media_ct,
                metadata: custom,
                data: media_bytes,
            },
        );
        StatusCode::OK
    }

    async fn handle_get(
        State(state): State<MockGcsState>,
        Path((bucket, key)): Path<(String, String)>,
        Query(params): Query<HashMap<String, String>>,
    ) -> Response {
        if bucket != "cosm-verified-local" {
            return StatusCode::NOT_FOUND.into_response();
        }
        let Some(obj) = state.objects.lock().expect("lock").get(&key).cloned() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if params.get("alt").map(String::as_str) == Some("media") {
            return (StatusCode::OK, obj.data).into_response();
        }
        // Return `size` as a JSON string to match Cloud Storage JSON API v1.
        axum::Json(json!({
            "name": key,
            "contentType": obj.content_type,
            "size": obj.data.len().to_string(),
            "metadata": obj.metadata,
        }))
        .into_response()
    }

    #[tokio::test]
    async fn uploads_multipart_reads_metadata_downloads_and_classifies_errors() {
        let state = MockGcsState::default();
        let app = Router::new()
            .route("/upload/storage/v1/b/{bucket}/o", post(handle_upload))
            .route("/storage/v1/b/{bucket}/o/{key}", get(handle_get))
            .with_state(state);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = GcsHttpStorageClient::new(format!("http://{addr}")).expect("client");
        let key = "space-1/obj-1/thumbnail_png/job-1/thumbnail.png";

        assert_eq!(
            client
                .get_object_metadata("cosm-verified-local", key)
                .await
                .expect("metadata check"),
            None
        );

        let mut custom_meta = BTreeMap::new();
        custom_meta.insert("cosmJobId".to_owned(), "job-1".to_owned());
        custom_meta.insert("cosmWidth".to_owned(), "320".to_owned());
        custom_meta.insert("cosmHeight".to_owned(), "240".to_owned());
        custom_meta.insert("cosmOutputFilename".to_owned(), "thumbnail.png".to_owned());
        custom_meta.insert("cosmTotalSizeBytes".to_owned(), "7".to_owned());

        let payload = b"pngdata".to_vec();
        client
            .upload_object(
                "cosm-verified-local",
                key,
                "image/png",
                &custom_meta,
                payload.clone(),
            )
            .await
            .expect("multipart upload should succeed");

        let fetched_meta = client
            .get_object_metadata("cosm-verified-local", key)
            .await
            .expect("metadata fetch")
            .expect("object should exist");
        assert_eq!(fetched_meta.content_type.as_deref(), Some("image/png"));
        assert_eq!(fetched_meta.size_bytes, Some(7));
        assert_eq!(fetched_meta.custom_metadata, custom_meta);

        let downloaded = client
            .download_object("cosm-verified-local", key)
            .await
            .expect("download should succeed");
        assert_eq!(downloaded, payload);

        // Payload containing the default boundary prefix must still round-trip intact.
        let tricky_key = "space-1/obj-1/thumbnail_png/job-2/thumbnail.png";
        let tricky_data = b"prefix--cosm_gcs_multipart_boundary_0--suffix".to_vec();
        assert_eq!(
            pick_multipart_boundary(b"{}", &tricky_data),
            "cosm_gcs_multipart_boundary_1"
        );
        client
            .upload_object(
                "cosm-verified-local",
                tricky_key,
                "image/png",
                &custom_meta,
                tricky_data.clone(),
            )
            .await
            .expect("collision-free multipart upload should succeed");
        assert_eq!(
            client
                .download_object("cosm-verified-local", tricky_key)
                .await
                .expect("download tricky"),
            tricky_data
        );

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

        // Verify mock strictly rejects non-string metadata values like fake-gcs-server.
        let raw_client = reqwest::Client::new();
        let bad_resp = raw_client
            .post(format!(
                "http://{addr}/upload/storage/v1/b/cosm-verified-local/o?uploadType=multipart"
            ))
            .header(
                reqwest::header::CONTENT_TYPE,
                "multipart/related; boundary=badb",
            )
            .body(
                "--badb\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n\
                 {\"name\":\"bad\",\"contentType\":\"image/png\",\"metadata\":{\"cosmWidth\":320}}\r\n\
                 --badb\r\nContent-Type: image/png\r\n\r\nx\r\n--badb--\r\n",
            )
            .send()
            .await
            .expect("bad upload request");
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

        server.abort();
    }

    #[test]
    fn deserializes_size_as_string_number_or_null_and_null_metadata() {
        let from_str: GcsObjectMetadataResponse =
            serde_json::from_str(r#"{"contentType":"image/png","size":"12345","metadata":null}"#)
                .expect("string size");
        assert_eq!(from_str.size, Some(12345));
        assert!(from_str.metadata.is_none());

        let from_num: GcsObjectMetadataResponse =
            serde_json::from_str(r#"{"size":678}"#).expect("numeric size");
        assert_eq!(from_num.size, Some(678));

        let from_empty: GcsObjectMetadataResponse =
            serde_json::from_str(r#"{"size":""}"#).expect("empty string size");
        assert_eq!(from_empty.size, None);

        let from_null: GcsObjectMetadataResponse =
            serde_json::from_str(r#"{"size":null}"#).expect("null size");
        assert_eq!(from_null.size, None);
    }
}
