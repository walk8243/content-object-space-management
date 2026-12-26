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

pub const DEFAULT_HOST: &str = "0.0.0.0";
pub const DEFAULT_PORT: u16 = 8081;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub host: IpAddr,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    InvalidHost { value: String, source: String },
    InvalidPort { value: String, source: String },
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

        Ok(Self { host, port })
    }

    pub fn socket_addr(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.port)
    }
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

    use super::{Config, ConfigError, DEFAULT_PORT, build_router, run};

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
    }

    #[test]
    fn config_parses_valid_host_and_port() {
        let config = Config::from_lookup(lookup_from(&[("HOST", "127.0.0.1"), ("PORT", "9090")]))
            .expect("valid config should succeed");
        assert_eq!(config.host, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(config.port, 9090);
    }

    #[test]
    fn config_rejects_invalid_host_or_port() {
        let bad_host = Config::from_lookup(lookup_from(&[("HOST", "not-an-ip")]));
        assert!(matches!(bad_host, Err(ConfigError::InvalidHost { .. })));

        let bad_port = Config::from_lookup(lookup_from(&[("PORT", "abc")]));
        assert!(matches!(bad_port, Err(ConfigError::InvalidPort { .. })));

        let overflow_port = Config::from_lookup(lookup_from(&[("PORT", "70000")]));
        assert!(matches!(
            overflow_port,
            Err(ConfigError::InvalidPort { .. })
        ));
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
