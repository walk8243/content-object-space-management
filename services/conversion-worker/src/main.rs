use std::process::ExitCode;

use conversion_worker::{Config, run, shutdown_signal};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(err) => {
            tracing::error!(error = %err, "failed to load configuration");
            return ExitCode::FAILURE;
        }
    };

    let addr = config.socket_addr();
    tracing::info!(
        service = "conversion-worker",
        version = env!("CARGO_PKG_VERSION"),
        %addr,
        "starting conversion-worker"
    );

    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!(%addr, error = %err, "failed to bind TCP listener");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = run(listener, shutdown_signal()).await {
        tracing::error!(error = %err, "server exited with error");
        return ExitCode::FAILURE;
    }

    tracing::info!(service = "conversion-worker", "shutdown complete");
    ExitCode::SUCCESS
}
