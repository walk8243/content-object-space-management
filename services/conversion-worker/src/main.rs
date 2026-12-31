use std::process::ExitCode;

use conversion_worker::{Config, run_service, shutdown_signal};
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
        gcp_project_id = %config.gcp_project_id,
        verified_bucket = %config.verified_bucket,
        storage_base_url = %config.storage_base_url,
        pubsub_base_url = %config.pubsub_base_url,
        jobs_subscription = %config.jobs_subscription,
        results_topic = %config.results_topic,
        lease_extension_secs = config.lease_extension_secs,
        lease_renew_interval_secs = config.lease_renew_interval_secs,
        modify_deadline_timeout_secs = config.modify_deadline_timeout_secs,
        max_lease_duration_secs = config.max_lease_duration_secs,
        shutdown_grace_secs = config.shutdown_grace_secs,
        max_delivery_attempts_fallback = config.max_delivery_attempts_fallback,
        worker_enabled = config.worker_enabled,
        "starting conversion-worker"
    );

    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!(%addr, error = %err, "failed to bind TCP listener");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = run_service(listener, config, shutdown_signal()).await {
        tracing::error!(error = %err, "conversion-worker exited with error");
        return ExitCode::FAILURE;
    }

    tracing::info!(service = "conversion-worker", "shutdown complete");
    ExitCode::SUCCESS
}
