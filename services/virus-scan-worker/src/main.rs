use std::process::ExitCode;

use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use virus_scan_worker::{Config, run_service, shutdown_signal};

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
        service = "virus-scan-worker",
        version = env!("CARGO_PKG_VERSION"),
        %addr,
        gcp_project_id = %config.gcp_project_id,
        quarantine_bucket = %config.quarantine_bucket,
        verified_bucket = %config.verified_bucket,
        storage_base_url = %config.storage_base_url,
        pubsub_base_url = %config.pubsub_base_url,
        quarantine_events_subscription = %config.quarantine_events_subscription,
        scan_results_topic = %config.scan_results_topic,
        clamd_host = %config.clamd_host,
        clamd_port = config.clamd_port,
        clamd_timeout_secs = config.clamd_timeout_secs,
        max_scan_size_bytes = config.max_scan_size_bytes,
        lease_extension_secs = config.lease_extension_secs,
        lease_renew_interval_secs = config.lease_renew_interval_secs,
        modify_deadline_timeout_secs = config.modify_deadline_timeout_secs,
        max_lease_duration_secs = config.max_lease_duration_secs,
        shutdown_grace_secs = config.shutdown_grace_secs,
        max_delivery_attempts_fallback = config.max_delivery_attempts_fallback,
        worker_enabled = config.worker_enabled,
        "starting virus-scan-worker"
    );

    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!(%addr, error = %err, "failed to bind TCP listener");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = run_service(listener, config, shutdown_signal()).await {
        tracing::error!(error = %err, "virus-scan-worker exited with error");
        return ExitCode::FAILURE;
    }

    tracing::info!(service = "virus-scan-worker", "shutdown complete");
    ExitCode::SUCCESS
}
