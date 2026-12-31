use std::collections::BTreeMap;

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Deserializer, Serialize};

pub const EVENT_TYPE_OBJECT_FINALIZE: &str = "OBJECT_FINALIZE";
pub const TYPE_NAME_ORIGINAL: &str = "original";

pub const META_COSM_JOB_ID: &str = "cosmJobId";
pub const META_COSM_SCAN_STATUS: &str = "cosmScanStatus";

pub const SCAN_STATUS_CLEAN: &str = "clean";
pub const SCAN_STATUS_INFECTED: &str = "infected";
pub const SCAN_STATUS_FAILED: &str = "failed";

pub const ERROR_VIRUS_DETECTED: &str = "virus_detected";
pub const ERROR_FILE_SIZE_OUT_OF_RANGE: &str = "file_size_out_of_range";
pub const ERROR_CLAMD_SIZE_LIMIT_EXCEEDED: &str = "clamd_size_limit_exceeded";
pub const ERROR_CONTENT_TYPE_MISMATCH: &str = "content_type_mismatch";
pub const ERROR_VERIFIED_METADATA_MISMATCH: &str = "verified_metadata_mismatch";
pub const ERROR_QUARANTINE_MISSING_OR_DELETED: &str = "quarantine_object_missing_or_deleted";
pub const ERROR_DELIVERY_ATTEMPTS_EXCEEDED: &str = "delivery_attempts_exceeded";
pub const ERROR_STORAGE_INVALID_REQUEST: &str = "storage_invalid_request";

/// Cloud Storage JSON API v1 encodes object `size` as a JSON string (e.g. `"12345"`),
/// while some mocks may emit a JSON integer or `null`.
pub(crate) fn deserialize_optional_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GcsNotificationPayload {
    pub bucket: String,
    pub name: String,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_u64")]
    pub size: Option<u64>,
    #[serde(default)]
    pub metadata: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedOriginalObjectKey {
    pub object_key: String,
    pub space_id: String,
    pub object_id: String,
    pub job_id: String,
    pub filename: String,
}

impl ParsedOriginalObjectKey {
    /// Parses `{space_id}/{object_id}/original/{original_job_id}/{filename}` enforcing
    /// lowercase UUID identifiers and clean path invariants matching `distribution-service`.
    pub fn parse(raw_key: &str) -> Result<Self, String> {
        if raw_key.is_empty() {
            return Err("object key must not be empty".to_owned());
        }
        if raw_key.starts_with('/') || raw_key.ends_with('/') {
            return Err("object key must not start or end with '/'".to_owned());
        }
        if raw_key.contains("..") || raw_key.contains('\\') {
            return Err("object key must not contain '..' or '\\'".to_owned());
        }
        if raw_key.bytes().any(|b| b <= 0x1f || b == 0x7f) {
            return Err("object key must not contain control characters".to_owned());
        }

        let mut parts = raw_key.split('/');
        let (Some(space_id), Some(object_id), Some(type_name), Some(job_id), Some(filename), None) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return Err(
                "object key must have exact 5 segments: {space_id}/{object_id}/original/{job_id}/{filename}"
                    .to_owned(),
            );
        };

        if type_name != TYPE_NAME_ORIGINAL {
            return Err(format!(
                "expected 3rd segment '{TYPE_NAME_ORIGINAL}', got '{type_name}'"
            ));
        }
        if !is_lowercase_uuid(space_id) {
            return Err(format!(
                "spaceId '{space_id}' is not a valid lowercase UUID"
            ));
        }
        if !is_lowercase_uuid(object_id) {
            return Err(format!(
                "objectId '{object_id}' is not a valid lowercase UUID"
            ));
        }
        if !is_lowercase_uuid(job_id) {
            return Err(format!("jobId '{job_id}' is not a valid lowercase UUID"));
        }
        if filename.is_empty() || filename != filename.trim() || filename == "." {
            return Err(format!(
                "filename '{filename}' must be a non-empty trimmed single segment"
            ));
        }

        Ok(Self {
            object_key: raw_key.to_owned(),
            space_id: space_id.to_owned(),
            object_id: object_id.to_owned(),
            job_id: job_id.to_owned(),
            filename: filename.to_owned(),
        })
    }
}

pub fn is_lowercase_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, &b) in bytes.iter().enumerate() {
        let is_hyphen = matches!(idx, 8 | 13 | 18 | 23);
        if is_hyphen {
            if b != b'-' {
                return false;
            }
        } else if !(b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return false;
        }
    }
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanResultMessage {
    pub job_id: String,
    pub space_id: String,
    pub object_id: String,
    pub bucket: Option<String>,
    pub object_key: String,
    pub status: String,
    pub content_type: Option<String>,
    pub size_bytes: Option<u64>,
    pub signature: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub scanned_at: String,
}

impl ScanResultMessage {
    pub fn clean(
        key: &ParsedOriginalObjectKey,
        verified_bucket: impl Into<String>,
        content_type: Option<String>,
        size_bytes: Option<u64>,
    ) -> Self {
        Self {
            job_id: key.job_id.clone(),
            space_id: key.space_id.clone(),
            object_id: key.object_id.clone(),
            bucket: Some(verified_bucket.into()),
            object_key: key.object_key.clone(),
            status: SCAN_STATUS_CLEAN.to_owned(),
            content_type,
            size_bytes,
            signature: None,
            error_code: None,
            error_message: None,
            scanned_at: now_rfc3339_millis(),
        }
    }

    pub fn infected(
        key: &ParsedOriginalObjectKey,
        quarantine_bucket: impl Into<String>,
        content_type: Option<String>,
        size_bytes: Option<u64>,
        signature: impl Into<String>,
    ) -> Self {
        let sig = signature.into();
        let msg = format!("Malware signature detected by clamd: {sig}");
        Self {
            job_id: key.job_id.clone(),
            space_id: key.space_id.clone(),
            object_id: key.object_id.clone(),
            bucket: Some(quarantine_bucket.into()),
            object_key: key.object_key.clone(),
            status: SCAN_STATUS_INFECTED.to_owned(),
            content_type,
            size_bytes,
            signature: Some(sig),
            error_code: Some(ERROR_VIRUS_DETECTED.to_owned()),
            error_message: Some(msg),
            scanned_at: now_rfc3339_millis(),
        }
    }

    pub fn failed(
        key: &ParsedOriginalObjectKey,
        quarantine_bucket: impl Into<String>,
        content_type: Option<String>,
        size_bytes: Option<u64>,
        error_code: impl Into<String>,
        error_message: impl Into<String>,
    ) -> Self {
        Self {
            job_id: key.job_id.clone(),
            space_id: key.space_id.clone(),
            object_id: key.object_id.clone(),
            bucket: Some(quarantine_bucket.into()),
            object_key: key.object_key.clone(),
            status: SCAN_STATUS_FAILED.to_owned(),
            content_type,
            size_bytes,
            signature: None,
            error_code: Some(error_code.into()),
            error_message: Some(error_message.into()),
            scanned_at: now_rfc3339_millis(),
        }
    }
}

fn now_rfc3339_millis() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests {
    use super::{
        ERROR_FILE_SIZE_OUT_OF_RANGE, ERROR_VIRUS_DETECTED, GcsNotificationPayload,
        ParsedOriginalObjectKey, SCAN_STATUS_CLEAN, SCAN_STATUS_FAILED, SCAN_STATUS_INFECTED,
        ScanResultMessage,
    };

    const VALID_KEY: &str = "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png";

    #[test]
    fn parses_valid_five_segment_original_key() {
        let parsed = ParsedOriginalObjectKey::parse(VALID_KEY).expect("valid key");
        assert_eq!(parsed.space_id, "00000000-0000-0000-0000-000000000001");
        assert_eq!(parsed.object_id, "11111111-1111-1111-1111-111111111111");
        assert_eq!(parsed.job_id, "22222222-2222-2222-2222-222222222222");
        assert_eq!(parsed.filename, "photo.png");
    }

    #[test]
    fn rejects_malformed_or_traversal_keys() {
        let bad_keys = [
            "",
            "/00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png/",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/thumbnail_png/22222222-2222-2222-2222-222222222222/photo.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/../evil.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/a..b.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/dir\\photo.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/.",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/ leadingspace.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/bad\0.png",
            "00000000-0000-0000-0000-00000000000A/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png",
            "not-a-uuid/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222",
            "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/sub/photo.png",
        ];
        for bad in bad_keys {
            assert!(
                ParsedOriginalObjectKey::parse(bad).is_err(),
                "expected key '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn deserializes_gcs_notification_payload_and_builds_scan_results() {
        let payload: GcsNotificationPayload = serde_json::from_str(
            r#"{
                "kind": "storage#object",
                "bucket": "cosm-quarantine-local",
                "name": "00000000-0000-0000-0000-000000000001/11111111-1111-1111-1111-111111111111/original/22222222-2222-2222-2222-222222222222/photo.png",
                "contentType": "image/png",
                "size": "1587",
                "metadata": { "cosm-object-id": "11111111-1111-1111-1111-111111111111" }
            }"#,
        )
        .expect("notification JSON");
        assert_eq!(payload.bucket, "cosm-quarantine-local");
        assert_eq!(payload.size, Some(1587));
        assert_eq!(payload.content_type.as_deref(), Some("image/png"));

        let key = ParsedOriginalObjectKey::parse(&payload.name).expect("valid key");
        let clean = ScanResultMessage::clean(
            &key,
            "cosm-verified-local",
            Some("image/png".to_owned()),
            Some(1587),
        );
        let clean_json = serde_json::to_value(&clean).expect("serialize clean");
        assert_eq!(clean_json["status"], SCAN_STATUS_CLEAN);
        assert_eq!(clean_json["bucket"], "cosm-verified-local");
        assert_eq!(clean_json["jobId"], "22222222-2222-2222-2222-222222222222");
        assert!(clean_json["signature"].is_null());
        assert!(clean_json["errorCode"].is_null());

        let infected = ScanResultMessage::infected(
            &key,
            "cosm-quarantine-local",
            Some("image/png".to_owned()),
            Some(68),
            "Win.Test.EICAR_HDB-1",
        );
        assert_eq!(infected.status, SCAN_STATUS_INFECTED);
        assert_eq!(infected.bucket.as_deref(), Some("cosm-quarantine-local"));
        assert_eq!(infected.signature.as_deref(), Some("Win.Test.EICAR_HDB-1"));
        assert_eq!(infected.error_code.as_deref(), Some(ERROR_VIRUS_DETECTED));

        let failed = ScanResultMessage::failed(
            &key,
            "cosm-quarantine-local",
            Some("image/png".to_owned()),
            Some(0),
            ERROR_FILE_SIZE_OUT_OF_RANGE,
            "file size 0 is out of range",
        );
        assert_eq!(failed.status, SCAN_STATUS_FAILED);
        assert_eq!(
            failed.error_code.as_deref(),
            Some(ERROR_FILE_SIZE_OUT_OF_RANGE)
        );
    }
}
