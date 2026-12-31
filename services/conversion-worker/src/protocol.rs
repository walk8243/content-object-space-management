use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

pub const TARGET_TYPE_THUMBNAIL_PNG: &str = "thumbnail_png";
pub const THUMBNAIL_FILENAME: &str = "thumbnail.png";
pub const THUMBNAIL_CONTENT_TYPE: &str = "image/png";
pub const THUMBNAIL_FORMAT_PNG: &str = "png";
pub const DEFAULT_MAX_LONG_EDGE: u32 = 320;

pub const META_COSM_JOB_ID: &str = "cosmJobId";
pub const META_COSM_WIDTH: &str = "cosmWidth";
pub const META_COSM_HEIGHT: &str = "cosmHeight";
pub const META_COSM_OUTPUT_FILENAME: &str = "cosmOutputFilename";
pub const META_COSM_TOTAL_SIZE_BYTES: &str = "cosmTotalSizeBytes";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionParams {
    #[serde(default = "default_max_long_edge")]
    pub max_long_edge: u32,
    #[serde(default = "default_format")]
    pub format: String,
}

impl Default for ConversionParams {
    fn default() -> Self {
        Self {
            max_long_edge: default_max_long_edge(),
            format: default_format(),
        }
    }
}

fn default_max_long_edge() -> u32 {
    DEFAULT_MAX_LONG_EDGE
}

fn default_format() -> String {
    THUMBNAIL_FORMAT_PNG.to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionJobMessage {
    pub job_id: String,
    pub space_id: String,
    pub object_id: String,
    pub target_type: String,
    pub source_bucket: String,
    pub source_object_key: String,
    #[serde(default)]
    pub source_content_type: Option<String>,
    pub target_bucket: String,
    pub target_object_key: String,
    #[serde(default)]
    pub params: Option<ConversionParams>,
    #[serde(default)]
    pub requested_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversionResultMessage {
    pub job_id: String,
    pub space_id: String,
    pub object_id: String,
    pub target_type: String,
    pub status: String,
    pub output_bucket: Option<String>,
    pub output_object_key: Option<String>,
    pub output_filename: Option<String>,
    pub content_type: Option<String>,
    pub size_bytes: Option<u64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub error_message: Option<String>,
    pub completed_at: String,
}

impl ConversionResultMessage {
    pub fn processing(job: &ConversionJobMessage) -> Self {
        Self {
            job_id: job.job_id.clone(),
            space_id: job.space_id.clone(),
            object_id: job.object_id.clone(),
            target_type: job.target_type.clone(),
            status: "processing".to_owned(),
            output_bucket: None,
            output_object_key: None,
            output_filename: None,
            content_type: None,
            size_bytes: None,
            width: None,
            height: None,
            error_message: None,
            completed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        }
    }

    pub fn ready(
        job: &ConversionJobMessage,
        output_object_key: String,
        output_filename: String,
        size_bytes: u64,
        width: u32,
        height: u32,
    ) -> Self {
        Self::ready_with_metadata(
            job,
            output_object_key,
            output_filename,
            Some(THUMBNAIL_CONTENT_TYPE.to_owned()),
            Some(size_bytes),
            Some(width),
            Some(height),
        )
    }

    pub fn ready_with_metadata(
        job: &ConversionJobMessage,
        output_object_key: String,
        output_filename: String,
        content_type: Option<String>,
        size_bytes: Option<u64>,
        width: Option<u32>,
        height: Option<u32>,
    ) -> Self {
        Self {
            job_id: job.job_id.clone(),
            space_id: job.space_id.clone(),
            object_id: job.object_id.clone(),
            target_type: job.target_type.clone(),
            status: "ready".to_owned(),
            output_bucket: Some(job.target_bucket.clone()),
            output_object_key: Some(output_object_key),
            output_filename: Some(output_filename),
            content_type,
            size_bytes,
            width,
            height,
            error_message: None,
            completed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        }
    }

    pub fn failed(job: &ConversionJobMessage, error_message: impl Into<String>) -> Self {
        Self {
            job_id: job.job_id.clone(),
            space_id: job.space_id.clone(),
            object_id: job.object_id.clone(),
            target_type: job.target_type.clone(),
            status: "failed".to_owned(),
            output_bucket: None,
            output_object_key: None,
            output_filename: None,
            content_type: None,
            size_bytes: None,
            width: None,
            height: None,
            error_message: Some(error_message.into()),
            completed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        }
    }
}
