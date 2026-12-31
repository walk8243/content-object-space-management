pub mod clamd;
pub mod magic;
pub mod protocol;
pub mod pubsub;
pub mod storage;
pub mod worker;

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub const DEFAULT_HOST: &str = "0.0.0.0";
pub const DEFAULT_PORT: u16 = 8083;
pub const DEFAULT_GCP_PROJECT_ID: &str = "cosm-local";
pub const DEFAULT_STORAGE_BASE_URL: &str = "https://storage.googleapis.com";
pub const DEFAULT_QUARANTINE_BUCKET: &str = "cosm-quarantine-local";
pub const DEFAULT_VERIFIED_BUCKET: &str = "cosm-verified-local";
pub const DEFAULT_PUBSUB_BASE_URL: &str = "https://pubsub.googleapis.com";
pub const DEFAULT_QUARANTINE_EVENTS_SUBSCRIPTION: &str = "cosm-quarantine-events-worker";
pub const DEFAULT_SCAN_RESULTS_TOPIC: &str = "cosm-scan-results";
pub const DEFAULT_CLAMD_HOST: &str = "clamav";
pub const DEFAULT_CLAMD_PORT: u16 = 3310;
pub const DEFAULT_CLAMD_TIMEOUT_SECS: u64 = 60;
pub const DEFAULT_MAX_SCAN_SIZE_BYTES: u64 = 10 * 1024 * 1024;
pub const DEFAULT_POLL_INTERVAL_MS: u64 = 1000;
pub const DEFAULT_LEASE_EXTENSION_SECS: u64 = 60;
pub const DEFAULT_LEASE_RENEW_INTERVAL_SECS: u64 = 20;
pub const DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS: u64 = 10;
pub const DEFAULT_MAX_LEASE_DURATION_SECS: u64 = 600;
pub const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 20;
pub const DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK: u32 = 10;
pub const MIN_LEASE_EXTENSION_SECS: u64 = 10;
pub const MAX_LEASE_EXTENSION_SECS: u64 = 600;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub host: IpAddr,
    pub port: u16,
    pub gcp_project_id: String,
    pub storage_base_url: String,
    pub quarantine_bucket: String,
    pub verified_bucket: String,
    pub pubsub_base_url: String,
    pub quarantine_events_subscription: String,
    pub scan_results_topic: String,
    pub clamd_host: String,
    pub clamd_port: u16,
    pub clamd_timeout_secs: u64,
    pub max_scan_size_bytes: u64,
    pub poll_interval_ms: u64,
    pub lease_extension_secs: u64,
    pub lease_renew_interval_secs: u64,
    pub modify_deadline_timeout_secs: u64,
    pub max_lease_duration_secs: u64,
    pub shutdown_grace_secs: u64,
    pub max_delivery_attempts_fallback: u32,
    pub worker_enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    InvalidHost {
        value: String,
        source: String,
    },
    InvalidPort {
        name: &'static str,
        value: String,
        source: String,
    },
    InvalidValue {
        name: &'static str,
        value: String,
    },
    InvalidBucketConfig {
        reason: String,
    },
    InvalidLeaseConfig {
        reason: String,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHost { value, source } => {
                write!(f, "invalid HOST value '{value}': {source}")
            }
            Self::InvalidPort {
                name,
                value,
                source,
            } => {
                write!(f, "invalid {name} value '{value}': {source}")
            }
            Self::InvalidValue { name, value } => {
                write!(f, "invalid {name} value '{value}'")
            }
            Self::InvalidBucketConfig { reason } => {
                write!(f, "invalid bucket configuration: {reason}")
            }
            Self::InvalidLeaseConfig { reason } => {
                write!(f, "invalid lease configuration: {reason}")
            }
        }
    }
}

impl Error for ConfigError {}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let host_raw = lookup("HOST").unwrap_or_else(|| DEFAULT_HOST.to_owned());
        let host = host_raw
            .parse::<IpAddr>()
            .map_err(|err| ConfigError::InvalidHost {
                value: host_raw,
                source: err.to_string(),
            })?;

        let port = lookup_port(&lookup, "PORT", DEFAULT_PORT, true)?;
        let clamd_port = lookup_port(&lookup, "CLAMD_PORT", DEFAULT_CLAMD_PORT, false)?;

        let gcp_project_id = lookup_non_empty(&lookup, "GCP_PROJECT_ID", DEFAULT_GCP_PROJECT_ID)?;
        let quarantine_bucket =
            lookup_non_empty(&lookup, "GCS_BUCKET_QUARANTINE", DEFAULT_QUARANTINE_BUCKET)?;
        let verified_bucket =
            lookup_non_empty(&lookup, "GCS_BUCKET_VERIFIED", DEFAULT_VERIFIED_BUCKET)?;
        if quarantine_bucket == verified_bucket {
            return Err(ConfigError::InvalidBucketConfig {
                reason: format!(
                    "GCS_BUCKET_QUARANTINE and GCS_BUCKET_VERIFIED must be distinct buckets (both '{quarantine_bucket}')"
                ),
            });
        }

        let quarantine_events_subscription = lookup_non_empty(
            &lookup,
            "PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS",
            DEFAULT_QUARANTINE_EVENTS_SUBSCRIPTION,
        )?;
        let scan_results_topic = lookup_non_empty(
            &lookup,
            "PUBSUB_TOPIC_SCAN_RESULTS",
            DEFAULT_SCAN_RESULTS_TOPIC,
        )?;
        let clamd_host = lookup_non_empty(&lookup, "CLAMD_HOST", DEFAULT_CLAMD_HOST)?;

        let storage_base_url =
            lookup_normalized_url(&lookup, "STORAGE_EMULATOR_HOST", DEFAULT_STORAGE_BASE_URL)?;
        let pubsub_base_url =
            lookup_normalized_url(&lookup, "PUBSUB_EMULATOR_HOST", DEFAULT_PUBSUB_BASE_URL)?;

        let clamd_timeout_secs =
            lookup_positive_u64(&lookup, "CLAMD_TIMEOUT_SECS", DEFAULT_CLAMD_TIMEOUT_SECS)?;
        let max_scan_size_bytes = lookup_positive_u64(
            &lookup,
            "WORKER_MAX_SCAN_SIZE_BYTES",
            DEFAULT_MAX_SCAN_SIZE_BYTES,
        )?;
        let poll_interval_ms =
            lookup_positive_u64(&lookup, "WORKER_POLL_INTERVAL_MS", DEFAULT_POLL_INTERVAL_MS)?;
        let lease_extension_secs = lookup_positive_u64(
            &lookup,
            "WORKER_LEASE_EXTENSION_SECS",
            DEFAULT_LEASE_EXTENSION_SECS,
        )?;
        let lease_renew_interval_secs = lookup_positive_u64(
            &lookup,
            "WORKER_LEASE_RENEW_INTERVAL_SECS",
            DEFAULT_LEASE_RENEW_INTERVAL_SECS,
        )?;
        let modify_deadline_timeout_secs = lookup_positive_u64(
            &lookup,
            "WORKER_MODIFY_DEADLINE_TIMEOUT_SECS",
            DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS,
        )?;
        let max_lease_duration_secs = lookup_positive_u64(
            &lookup,
            "WORKER_MAX_LEASE_DURATION_SECS",
            DEFAULT_MAX_LEASE_DURATION_SECS,
        )?;
        let shutdown_grace_secs = lookup_positive_u64(
            &lookup,
            "WORKER_SHUTDOWN_GRACE_SECS",
            DEFAULT_SHUTDOWN_GRACE_SECS,
        )?;
        let max_delivery_attempts_fallback = lookup_u32(
            &lookup,
            "WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK",
            DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK,
        )?;

        validate_lease_config(
            lease_extension_secs,
            lease_renew_interval_secs,
            modify_deadline_timeout_secs,
            max_lease_duration_secs,
        )?;

        let worker_enabled = match lookup("WORKER_ENABLED") {
            Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => {
                    return Err(ConfigError::InvalidValue {
                        name: "WORKER_ENABLED",
                        value: raw,
                    });
                }
            },
            None => true,
        };

        Ok(Self {
            host,
            port,
            gcp_project_id,
            storage_base_url,
            quarantine_bucket,
            verified_bucket,
            pubsub_base_url,
            quarantine_events_subscription,
            scan_results_topic,
            clamd_host,
            clamd_port,
            clamd_timeout_secs,
            max_scan_size_bytes,
            poll_interval_ms,
            lease_extension_secs,
            lease_renew_interval_secs,
            modify_deadline_timeout_secs,
            max_lease_duration_secs,
            shutdown_grace_secs,
            max_delivery_attempts_fallback,
            worker_enabled,
        })
    }

    pub fn socket_addr(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.port)
    }
}

fn validate_lease_config(
    lease_extension_secs: u64,
    lease_renew_interval_secs: u64,
    modify_deadline_timeout_secs: u64,
    max_lease_duration_secs: u64,
) -> Result<(), ConfigError> {
    if !(MIN_LEASE_EXTENSION_SECS..=MAX_LEASE_EXTENSION_SECS).contains(&lease_extension_secs) {
        return Err(ConfigError::InvalidLeaseConfig {
            reason: format!(
                "WORKER_LEASE_EXTENSION_SECS must be between {MIN_LEASE_EXTENSION_SECS} and {MAX_LEASE_EXTENSION_SECS}, got {lease_extension_secs}"
            ),
        });
    }
    if lease_renew_interval_secs.saturating_mul(3) > lease_extension_secs {
        return Err(ConfigError::InvalidLeaseConfig {
            reason: format!(
                "WORKER_LEASE_RENEW_INTERVAL_SECS * 3 ({} * 3) must be <= WORKER_LEASE_EXTENSION_SECS ({lease_extension_secs})",
                lease_renew_interval_secs
            ),
        });
    }
    if modify_deadline_timeout_secs >= lease_renew_interval_secs {
        return Err(ConfigError::InvalidLeaseConfig {
            reason: format!(
                "WORKER_MODIFY_DEADLINE_TIMEOUT_SECS ({modify_deadline_timeout_secs}) must be < WORKER_LEASE_RENEW_INTERVAL_SECS ({lease_renew_interval_secs})"
            ),
        });
    }
    if max_lease_duration_secs < lease_extension_secs {
        return Err(ConfigError::InvalidLeaseConfig {
            reason: format!(
                "WORKER_MAX_LEASE_DURATION_SECS ({max_lease_duration_secs}) must be >= WORKER_LEASE_EXTENSION_SECS ({lease_extension_secs})"
            ),
        });
    }
    Ok(())
}

fn lookup_port<F>(
    lookup: &F,
    key: &'static str,
    default_value: u16,
    allow_zero: bool,
) -> Result<u16, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key) {
        Some(raw) => {
            let parsed = raw
                .trim()
                .parse::<u16>()
                .map_err(|err| ConfigError::InvalidPort {
                    name: key,
                    value: raw.clone(),
                    source: err.to_string(),
                })?;
            if !allow_zero && parsed == 0 {
                return Err(ConfigError::InvalidPort {
                    name: key,
                    value: raw,
                    source: "port must be between 1 and 65535".to_owned(),
                });
            }
            Ok(parsed)
        }
        None => Ok(default_value),
    }
}

fn lookup_positive_u64<F>(
    lookup: &F,
    key: &'static str,
    default_value: u64,
) -> Result<u64, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key) {
        Some(raw) => {
            let parsed = raw
                .trim()
                .parse::<u64>()
                .map_err(|_| ConfigError::InvalidValue {
                    name: key,
                    value: raw.clone(),
                })?;
            if parsed == 0 {
                return Err(ConfigError::InvalidValue {
                    name: key,
                    value: raw,
                });
            }
            Ok(parsed)
        }
        None => Ok(default_value),
    }
}

fn lookup_u32<F>(lookup: &F, key: &'static str, default_value: u32) -> Result<u32, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key) {
        Some(raw) => raw
            .trim()
            .parse::<u32>()
            .map_err(|_| ConfigError::InvalidValue {
                name: key,
                value: raw,
            }),
        None => Ok(default_value),
    }
}

fn lookup_non_empty<F>(
    lookup: &F,
    key: &'static str,
    default_value: &str,
) -> Result<String, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key) {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(ConfigError::InvalidValue {
                    name: key,
                    value: raw,
                });
            }
            Ok(trimmed.to_owned())
        }
        None => Ok(default_value.to_owned()),
    }
}

fn lookup_normalized_url<F>(
    lookup: &F,
    key: &'static str,
    default_value: &str,
) -> Result<String, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key) {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(default_value.to_owned());
            }
            Ok(normalize_base_url(trimmed))
        }
        None => Ok(default_value.to_owned()),
    }
}

pub fn normalize_base_url(raw: &str) -> String {
    let mut url = raw.trim().to_owned();
    if !url.starts_with("http://") && !url.starts_with("https://") {
        url = format!("http://{url}");
    }
    while url.ends_with('/') {
        url.pop();
    }
    url
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub service: &'static str,
}

pub fn build_router() -> Router {
    Router::new().route("/health", get(health_handler))
}

async fn health_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(HealthResponse {
            status: "ok",
            service: "virus-scan-worker",
        }),
    )
}

pub async fn run<F>(listener: TcpListener, shutdown: F) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let addr = listener.local_addr()?;
    tracing::info!(%addr, service = "virus-scan-worker", "health server listening");

    axum::serve(listener, build_router())
        .with_graceful_shutdown(shutdown)
        .await?;

    tracing::info!(service = "virus-scan-worker", "health server stopped");
    Ok(())
}

pub async fn run_service<F>(
    listener: TcpListener,
    config: Config,
    shutdown: F,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: Future<Output = ()> + Send + 'static,
{
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let worker_handle = if config.worker_enabled {
        let storage = storage::GcsHttpStorageClient::new(config.storage_base_url.clone())?;
        let pubsub = pubsub::GcpHttpPubSubClient::new(
            config.pubsub_base_url.clone(),
            config.gcp_project_id.clone(),
        )?;
        let scanner = clamd::TcpClamdScanner::new(
            config.clamd_host.clone(),
            config.clamd_port,
            Duration::from_secs(config.clamd_timeout_secs),
        );
        let scan_worker = worker::VirusScanWorker::from_config(&config, storage, pubsub, scanner);
        let worker_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            scan_worker.run(worker_rx).await;
        }))
    } else {
        tracing::info!("virus scan worker loop disabled via WORKER_ENABLED=false");
        None
    };

    let mut server_rx = shutdown_rx;
    let server_shutdown = async move {
        let _ = server_rx.changed().await;
    };

    let server_task = tokio::spawn(run(listener, server_shutdown));

    shutdown.await;
    let _ = shutdown_tx.send(true);

    let server_result = server_task.await?;
    if let Some(handle) = worker_handle {
        handle.await?;
    }
    server_result?;
    Ok(())
}

pub async fn shutdown_signal() {
    let ctrl_c = async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => tracing::info!("received Ctrl+C signal, starting graceful shutdown"),
            Err(err) => {
                tracing::error!(error = %err, "failed to install Ctrl+C handler");
                #[cfg(unix)]
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
                tracing::info!("received SIGTERM signal, starting graceful shutdown");
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::{IpAddr, Ipv4Addr};

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use http_body_util::BodyExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tower::ServiceExt;

    use super::{
        Config, ConfigError, DEFAULT_CLAMD_HOST, DEFAULT_CLAMD_PORT, DEFAULT_CLAMD_TIMEOUT_SECS,
        DEFAULT_LEASE_EXTENSION_SECS, DEFAULT_LEASE_RENEW_INTERVAL_SECS,
        DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK, DEFAULT_MAX_LEASE_DURATION_SECS,
        DEFAULT_MAX_SCAN_SIZE_BYTES, DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS, DEFAULT_PORT,
        DEFAULT_PUBSUB_BASE_URL, DEFAULT_QUARANTINE_BUCKET, DEFAULT_SHUTDOWN_GRACE_SECS,
        DEFAULT_STORAGE_BASE_URL, DEFAULT_VERIFIED_BUCKET, build_router, run,
    };

    fn lookup_from<'a>(entries: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        let map: HashMap<&str, &str> = entries.iter().copied().collect();
        move |key| map.get(key).map(|value| (*value).to_owned())
    }

    #[tokio::test]
    async fn health_endpoint_returns_ok_json_and_no_store() {
        let response = build_router()
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("router should respond");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );

        let body = response
            .into_body()
            .collect()
            .await
            .expect("body should collect")
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("valid JSON");
        assert_eq!(
            json,
            serde_json::json!({
                "status": "ok",
                "service": "virus-scan-worker"
            })
        );
    }

    #[test]
    fn config_uses_defaults_and_rejects_invalid_buckets_ports_and_lease_invariants() {
        let cfg = Config::from_lookup(lookup_from(&[])).expect("default config");
        assert_eq!(cfg.host, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(cfg.port, DEFAULT_PORT);
        assert_eq!(cfg.quarantine_bucket, DEFAULT_QUARANTINE_BUCKET);
        assert_eq!(cfg.verified_bucket, DEFAULT_VERIFIED_BUCKET);
        assert_eq!(cfg.storage_base_url, DEFAULT_STORAGE_BASE_URL);
        assert_eq!(cfg.pubsub_base_url, DEFAULT_PUBSUB_BASE_URL);
        assert_eq!(cfg.clamd_host, DEFAULT_CLAMD_HOST);
        assert_eq!(cfg.clamd_port, DEFAULT_CLAMD_PORT);
        assert_eq!(cfg.clamd_timeout_secs, DEFAULT_CLAMD_TIMEOUT_SECS);
        assert_eq!(cfg.max_scan_size_bytes, DEFAULT_MAX_SCAN_SIZE_BYTES);
        assert_eq!(cfg.lease_extension_secs, DEFAULT_LEASE_EXTENSION_SECS);
        assert_eq!(
            cfg.lease_renew_interval_secs,
            DEFAULT_LEASE_RENEW_INTERVAL_SECS
        );
        assert_eq!(
            cfg.modify_deadline_timeout_secs,
            DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS
        );
        assert_eq!(cfg.max_lease_duration_secs, DEFAULT_MAX_LEASE_DURATION_SECS);
        assert_eq!(cfg.shutdown_grace_secs, DEFAULT_SHUTDOWN_GRACE_SECS);
        assert_eq!(
            cfg.max_delivery_attempts_fallback,
            DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK
        );
        assert!(cfg.worker_enabled);

        // Distinct buckets enforced.
        let same_bucket = Config::from_lookup(lookup_from(&[
            ("GCS_BUCKET_QUARANTINE", "same"),
            ("GCS_BUCKET_VERIFIED", "same"),
        ]));
        assert!(matches!(
            same_bucket,
            Err(ConfigError::InvalidBucketConfig { .. })
        ));

        // CLAMD_PORT cannot be 0.
        let zero_clamd_port = Config::from_lookup(lookup_from(&[("CLAMD_PORT", "0")]));
        assert!(matches!(
            zero_clamd_port,
            Err(ConfigError::InvalidPort { .. })
        ));

        // Lease boundaries & violations.
        assert!(
            Config::from_lookup(lookup_from(&[
                ("WORKER_LEASE_EXTENSION_SECS", "10"),
                ("WORKER_LEASE_RENEW_INTERVAL_SECS", "3"),
                ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "2"),
                ("WORKER_MAX_LEASE_DURATION_SECS", "10"),
            ]))
            .is_ok()
        );
        assert!(matches!(
            Config::from_lookup(lookup_from(&[("WORKER_LEASE_EXTENSION_SECS", "9")])),
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));
        assert!(matches!(
            Config::from_lookup(lookup_from(&[("WORKER_LEASE_EXTENSION_SECS", "601")])),
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));
        assert!(matches!(
            Config::from_lookup(lookup_from(&[
                ("WORKER_LEASE_EXTENSION_SECS", "60"),
                ("WORKER_LEASE_RENEW_INTERVAL_SECS", "21"),
                ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "5"),
            ])),
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));
        assert!(matches!(
            Config::from_lookup(lookup_from(&[
                ("WORKER_LEASE_EXTENSION_SECS", "60"),
                ("WORKER_LEASE_RENEW_INTERVAL_SECS", "20"),
                ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "20"),
            ])),
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));
        assert!(matches!(
            Config::from_lookup(lookup_from(&[
                ("WORKER_LEASE_EXTENSION_SECS", "60"),
                ("WORKER_MAX_LEASE_DURATION_SECS", "59"),
            ])),
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));
    }

    #[tokio::test]
    async fn run_serves_health_and_shuts_down_gracefully() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = oneshot::channel::<()>();

        let server = tokio::spawn(run(listener, async move {
            let _ = rx.await;
        }));

        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");

        let mut response = String::new();
        stream.read_to_string(&mut response).await.expect("read");
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("virus-scan-worker"));

        tx.send(()).expect("shutdown");
        assert!(server.await.expect("join").is_ok());
    }
}
