pub mod protocol;
pub mod pubsub;
pub mod storage;
pub mod thumbnail;
pub mod worker;

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub const DEFAULT_HOST: &str = "0.0.0.0";
pub const DEFAULT_PORT: u16 = 8081;
pub const DEFAULT_GCP_PROJECT_ID: &str = "cosm-local";
pub const DEFAULT_STORAGE_BASE_URL: &str = "https://storage.googleapis.com";
pub const DEFAULT_VERIFIED_BUCKET: &str = "cosm-verified-local";
pub const DEFAULT_PUBSUB_BASE_URL: &str = "https://pubsub.googleapis.com";
pub const DEFAULT_JOBS_SUBSCRIPTION: &str = "cosm-conversion-jobs-worker";
pub const DEFAULT_RESULTS_TOPIC: &str = "cosm-conversion-results";
pub const DEFAULT_POLL_INTERVAL_MS: u64 = 1000;
pub const DEFAULT_LEASE_EXTENSION_SECS: u64 = 60;
pub const DEFAULT_LEASE_RENEW_INTERVAL_SECS: u64 = 20;
pub const DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS: u64 = 10;
pub const DEFAULT_MAX_LEASE_DURATION_SECS: u64 = 1800;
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
    pub verified_bucket: String,
    pub pubsub_base_url: String,
    pub jobs_subscription: String,
    pub results_topic: String,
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
    InvalidHost { value: String, source: String },
    InvalidPort { value: String, source: String },
    InvalidValue { name: &'static str, value: String },
    InvalidLeaseConfig { reason: String },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHost { value, source } => {
                write!(f, "invalid HOST value '{value}': {source}")
            }
            Self::InvalidPort { value, source } => {
                write!(f, "invalid PORT value '{value}': {source}")
            }
            Self::InvalidValue { name, value } => {
                write!(f, "invalid {name} value '{value}'")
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

        let port = match lookup("PORT") {
            Some(port_raw) => port_raw
                .parse::<u16>()
                .map_err(|err| ConfigError::InvalidPort {
                    value: port_raw,
                    source: err.to_string(),
                })?,
            None => DEFAULT_PORT,
        };

        let gcp_project_id = lookup_non_empty(&lookup, "GCP_PROJECT_ID", DEFAULT_GCP_PROJECT_ID)?;
        let verified_bucket =
            lookup_non_empty(&lookup, "GCS_BUCKET_VERIFIED", DEFAULT_VERIFIED_BUCKET)?;
        let jobs_subscription = lookup_non_empty(
            &lookup,
            "PUBSUB_SUBSCRIPTION_CONVERSION_JOBS",
            DEFAULT_JOBS_SUBSCRIPTION,
        )?;
        let results_topic = lookup_non_empty(
            &lookup,
            "PUBSUB_TOPIC_CONVERSION_RESULTS",
            DEFAULT_RESULTS_TOPIC,
        )?;

        let storage_base_url =
            lookup_normalized_url(&lookup, "STORAGE_EMULATOR_HOST", DEFAULT_STORAGE_BASE_URL)?;
        let pubsub_base_url =
            lookup_normalized_url(&lookup, "PUBSUB_EMULATOR_HOST", DEFAULT_PUBSUB_BASE_URL)?;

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
            verified_bucket,
            pubsub_base_url,
            jobs_subscription,
            results_topic,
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
            service: "conversion-worker",
        }),
    )
}

pub async fn run<F>(listener: TcpListener, shutdown: F) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let addr = listener.local_addr()?;
    tracing::info!(%addr, service = "conversion-worker", "health server listening");

    axum::serve(listener, build_router())
        .with_graceful_shutdown(shutdown)
        .await?;

    tracing::info!(service = "conversion-worker", "health server stopped");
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
        let conversion_worker = worker::ConversionWorker::from_config(&config, storage, pubsub);
        let worker_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            conversion_worker.run(worker_rx).await;
        }))
    } else {
        tracing::info!("conversion worker loop disabled via WORKER_ENABLED=false");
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
        Config, ConfigError, DEFAULT_LEASE_EXTENSION_SECS, DEFAULT_LEASE_RENEW_INTERVAL_SECS,
        DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK, DEFAULT_MAX_LEASE_DURATION_SECS,
        DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS, DEFAULT_PORT, DEFAULT_PUBSUB_BASE_URL,
        DEFAULT_SHUTDOWN_GRACE_SECS, DEFAULT_STORAGE_BASE_URL, build_router, normalize_base_url,
        run,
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
        let json: serde_json::Value =
            serde_json::from_slice(&body).expect("body should be valid JSON");

        assert_eq!(
            json,
            serde_json::json!({
                "status": "ok",
                "service": "conversion-worker"
            })
        );
    }

    #[tokio::test]
    async fn unknown_route_returns_not_found() {
        let response = build_router()
            .oneshot(
                Request::builder()
                    .uri("/unknown")
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("router should respond");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn config_uses_defaults_when_env_unset() {
        let config = Config::from_lookup(lookup_from(&[])).expect("default config should succeed");
        assert_eq!(config.host, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(config.port, DEFAULT_PORT);
        assert_eq!(config.socket_addr().to_string(), "0.0.0.0:8081");
        assert_eq!(config.storage_base_url, DEFAULT_STORAGE_BASE_URL);
        assert_eq!(config.pubsub_base_url, DEFAULT_PUBSUB_BASE_URL);
        assert_eq!(config.lease_extension_secs, DEFAULT_LEASE_EXTENSION_SECS);
        assert_eq!(
            config.lease_renew_interval_secs,
            DEFAULT_LEASE_RENEW_INTERVAL_SECS
        );
        assert_eq!(
            config.modify_deadline_timeout_secs,
            DEFAULT_MODIFY_DEADLINE_TIMEOUT_SECS
        );
        assert_eq!(
            config.max_lease_duration_secs,
            DEFAULT_MAX_LEASE_DURATION_SECS
        );
        assert_eq!(config.shutdown_grace_secs, DEFAULT_SHUTDOWN_GRACE_SECS);
        assert_eq!(
            config.max_delivery_attempts_fallback,
            DEFAULT_MAX_DELIVERY_ATTEMPTS_FALLBACK
        );
        assert!(config.worker_enabled);
    }

    #[test]
    fn config_parses_valid_host_port_and_emulators() {
        let config = Config::from_lookup(lookup_from(&[
            ("HOST", "127.0.0.1"),
            ("PORT", "9090"),
            ("STORAGE_EMULATOR_HOST", "http://gcs-emulator:4443/"),
            ("PUBSUB_EMULATOR_HOST", "pubsub-emulator:8085"),
            ("WORKER_POLL_INTERVAL_MS", "250"),
            ("WORKER_LEASE_EXTENSION_SECS", "90"),
            ("WORKER_LEASE_RENEW_INTERVAL_SECS", "30"),
            ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "15"),
            ("WORKER_MAX_LEASE_DURATION_SECS", "600"),
            ("WORKER_SHUTDOWN_GRACE_SECS", "15"),
            ("WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK", "0"),
            ("WORKER_ENABLED", "false"),
        ]))
        .expect("valid config should succeed");
        assert_eq!(config.host, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(config.port, 9090);
        assert_eq!(config.storage_base_url, "http://gcs-emulator:4443");
        assert_eq!(config.pubsub_base_url, "http://pubsub-emulator:8085");
        assert_eq!(config.poll_interval_ms, 250);
        assert_eq!(config.lease_extension_secs, 90);
        assert_eq!(config.lease_renew_interval_secs, 30);
        assert_eq!(config.modify_deadline_timeout_secs, 15);
        assert_eq!(config.max_lease_duration_secs, 600);
        assert_eq!(config.shutdown_grace_secs, 15);
        assert_eq!(config.max_delivery_attempts_fallback, 0);
        assert!(!config.worker_enabled);
        assert_eq!(
            normalize_base_url("https://storage.googleapis.com///"),
            "https://storage.googleapis.com"
        );
    }

    #[test]
    fn config_accepts_lease_boundaries_and_rejects_invariant_violations() {
        let min_boundary = Config::from_lookup(lookup_from(&[
            ("WORKER_LEASE_EXTENSION_SECS", "10"),
            ("WORKER_LEASE_RENEW_INTERVAL_SECS", "3"),
            ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "2"),
            ("WORKER_MAX_LEASE_DURATION_SECS", "10"),
        ]))
        .expect("minimum boundary should succeed");
        assert_eq!(min_boundary.lease_extension_secs, 10);

        let max_boundary = Config::from_lookup(lookup_from(&[
            ("WORKER_LEASE_EXTENSION_SECS", "600"),
            ("WORKER_LEASE_RENEW_INTERVAL_SECS", "200"),
            ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "199"),
            ("WORKER_MAX_LEASE_DURATION_SECS", "600"),
        ]))
        .expect("maximum boundary should succeed");
        assert_eq!(max_boundary.lease_extension_secs, 600);

        let lease_too_low =
            Config::from_lookup(lookup_from(&[("WORKER_LEASE_EXTENSION_SECS", "9")]));
        assert!(matches!(
            lease_too_low,
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));

        let lease_too_high =
            Config::from_lookup(lookup_from(&[("WORKER_LEASE_EXTENSION_SECS", "601")]));
        assert!(matches!(
            lease_too_high,
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));

        let renew_too_slow = Config::from_lookup(lookup_from(&[
            ("WORKER_LEASE_EXTENSION_SECS", "60"),
            ("WORKER_LEASE_RENEW_INTERVAL_SECS", "21"),
            ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "5"),
        ]));
        assert!(matches!(
            renew_too_slow,
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));

        let timeout_eq_renew = Config::from_lookup(lookup_from(&[
            ("WORKER_LEASE_EXTENSION_SECS", "60"),
            ("WORKER_LEASE_RENEW_INTERVAL_SECS", "20"),
            ("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "20"),
        ]));
        assert!(matches!(
            timeout_eq_renew,
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));

        let timeout_zero =
            Config::from_lookup(lookup_from(&[("WORKER_MODIFY_DEADLINE_TIMEOUT_SECS", "0")]));
        assert!(matches!(
            timeout_zero,
            Err(ConfigError::InvalidValue { .. })
        ));

        let max_lease_below_lease = Config::from_lookup(lookup_from(&[
            ("WORKER_LEASE_EXTENSION_SECS", "60"),
            ("WORKER_MAX_LEASE_DURATION_SECS", "59"),
        ]));
        assert!(matches!(
            max_lease_below_lease,
            Err(ConfigError::InvalidLeaseConfig { .. })
        ));

        let shutdown_grace_zero =
            Config::from_lookup(lookup_from(&[("WORKER_SHUTDOWN_GRACE_SECS", "0")]));
        assert!(matches!(
            shutdown_grace_zero,
            Err(ConfigError::InvalidValue { .. })
        ));

        let bad_fallback = Config::from_lookup(lookup_from(&[(
            "WORKER_MAX_DELIVERY_ATTEMPTS_FALLBACK",
            "abc",
        )]));
        assert!(matches!(
            bad_fallback,
            Err(ConfigError::InvalidValue { .. })
        ));
    }

    #[test]
    fn config_rejects_invalid_values() {
        let bad_host = Config::from_lookup(lookup_from(&[("HOST", "not-an-ip")]));
        assert!(matches!(bad_host, Err(ConfigError::InvalidHost { .. })));

        let bad_port = Config::from_lookup(lookup_from(&[("PORT", "abc")]));
        assert!(matches!(bad_port, Err(ConfigError::InvalidPort { .. })));

        let overflow_port = Config::from_lookup(lookup_from(&[("PORT", "70000")]));
        assert!(matches!(
            overflow_port,
            Err(ConfigError::InvalidPort { .. })
        ));

        let bad_poll = Config::from_lookup(lookup_from(&[("WORKER_POLL_INTERVAL_MS", "0")]));
        assert!(matches!(bad_poll, Err(ConfigError::InvalidValue { .. })));

        let bad_enabled = Config::from_lookup(lookup_from(&[("WORKER_ENABLED", "maybe")]));
        assert!(matches!(bad_enabled, Err(ConfigError::InvalidValue { .. })));
    }

    #[tokio::test]
    async fn run_serves_health_and_shuts_down_gracefully() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let addr = listener.local_addr().expect("addr should resolve");
        let (tx, rx) = oneshot::channel::<()>();

        let server = tokio::spawn(run(listener, async move {
            let _ = rx.await;
        }));

        let mut stream = TcpStream::connect(addr)
            .await
            .expect("client should connect");
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("request write should succeed");

        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("response read should succeed");

        assert!(
            response.starts_with("HTTP/1.1 200 OK"),
            "unexpected status line: {response}"
        );
        assert!(
            response.contains("conversion-worker"),
            "unexpected body: {response}"
        );

        tx.send(()).expect("shutdown signal should send");
        let result = server.await.expect("server task should join");
        assert!(result.is_ok(), "server should exit cleanly: {result:?}");
    }
}
