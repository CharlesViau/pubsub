mod authentication_setup;
mod command;
mod defaults;
mod environment;
mod error;
mod options;

#[cfg(test)]
pub(crate) use command::server_command;
pub(crate) use error::ServerError;
pub(crate) use options::ServerOptions;

use ::relay::{QuicServer, QuicServerError, RelayMetrics};
use communication::quic;
use communication::quic::tls::{
    server_config_from_pem, server_config_with_optional_client_auth_from_pem,
};
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

pub(crate) fn run() -> ExitCode {
    // First of all: the file is read into the environment of the process,
    // which is only sound while no other thread exists.
    let settings_file_read = match environment::load_file() {
        Ok(read) => read,
        Err(error) => return failure(ServerError::SettingsFile(error)),
    };
    let options =
        ServerOptions::try_parse_from(std::env::args_os()).unwrap_or_else(|error| error.exit());
    start_logging(options.log_level);
    if settings_file_read {
        tracing::info!(file = environment::FILE, "settings file read");
    }
    match start(options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => failure(error),
    }
}

fn failure(error: ServerError) -> ExitCode {
    eprintln!("{error}");
    ExitCode::FAILURE
}

/// Writes log events to standard error, leaving standard output to the
/// listening announcement that scripts wait for.
fn start_logging(level: tracing::Level) {
    let _ = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(io::stderr)
        .try_init();
}

fn start(options: ServerOptions) -> Result<(), ServerError> {
    let tls = load_tls_identity(&options)?;
    let runtime = build_runtime(options.worker_threads)?;
    runtime.block_on(serve(options, tls))
}

fn load_tls_identity(options: &ServerOptions) -> Result<quic::ServerConfig, ServerError> {
    let certificate = read_identity(&options.certificate)?;
    let private_key = read_identity(&options.private_key)?;
    match &options.service_ca {
        Some(path) => Ok(server_config_with_optional_client_auth_from_pem(
            &certificate,
            &private_key,
            &read_identity(path)?,
        )?),
        None => Ok(server_config_from_pem(&certificate, &private_key)?),
    }
}

fn build_runtime(worker_threads: Option<NonZeroUsize>) -> Result<Runtime, ServerError> {
    let mut runtime = Builder::new_multi_thread();
    runtime.enable_all();
    if let Some(workers) = worker_threads {
        runtime.worker_threads(workers.get());
    }
    runtime.build().map_err(ServerError::Runtime)
}

async fn serve(mut options: ServerOptions, tls: quic::ServerConfig) -> Result<(), ServerError> {
    options.server.authentication =
        authentication_setup::create_gateway(options.oidc.take()).await?;
    let listen_error = |source| ServerError::Listen {
        address: options.address,
        source,
    };
    let server = QuicServer::bind(options.address, tls, options.server).map_err(listen_error)?;
    let address = server
        .local_addr()
        .map_err(|error| listen_error(error.into()))?;
    println!("QUIC server listening on {address}. Press Ctrl+C to stop.");
    tracing::info!(%address, "relay started");
    let metrics = server.metrics();
    let report = options
        .stats_interval
        .map(|interval| tokio::spawn(report_totals(metrics.clone(), interval)));
    let result = serve_until(server, tokio::signal::ctrl_c(), options.shutdown_timeout).await;
    if let Some(report) = report {
        report.abort();
    }
    log_totals(&metrics);
    tracing::info!("relay stopped");
    result
}

async fn report_totals(metrics: Arc<RelayMetrics>, interval: Duration) {
    let mut ticks = tokio::time::interval(interval);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        log_totals(&metrics);
    }
}

fn log_totals(metrics: &RelayMetrics) {
    let totals = metrics.snapshot();
    tracing::info!(
        connections_accepted = totals.connections_accepted,
        connections_refused = totals.connections_refused,
        connections_closed = totals.connections_closed,
        authentications_rejected = totals.authentications_rejected,
        sessions_expired = totals.sessions_expired,
        slow_clients_disconnected = totals.slow_clients_disconnected,
        clients_disconnected_by_service = totals.clients_disconnected_by_service,
        publications_rejected_busy = totals.publications_rejected_busy,
        publications_rate_limited = totals.publications_rate_limited,
        publications_too_large = totals.publications_too_large,
        unreliable_deliveries_dropped = totals.unreliable_deliveries_dropped,
        unreliable_mailbox_overflows = totals.unreliable_mailbox_overflows,
        "relay totals"
    );
}

fn read_identity(path: &Path) -> Result<Vec<u8>, ServerError> {
    std::fs::read(path).map_err(|source| ServerError::ReadIdentity {
        path: path.to_owned(),
        source,
    })
}

pub(crate) async fn serve_until(
    mut server: QuicServer,
    shutdown_signal: impl Future<Output = io::Result<()>>,
    shutdown_timeout: Duration,
) -> Result<(), ServerError> {
    let outcome = tokio::select! {
        result = server.wait() => result.map(|_| ()).map_err(ServerError::Server),
        result = shutdown_signal => result.map_err(ServerError::Signal),
    };
    let cleanup = shut_down(server, shutdown_timeout).await;
    outcome.and(cleanup)
}

async fn shut_down(server: QuicServer, timeout: Duration) -> Result<(), ServerError> {
    let result = tokio::time::timeout(timeout, server.shutdown())
        .await
        .map_err(|_| ServerError::ShutdownTimedOut(timeout))?;
    match result {
        Ok(_) | Err(QuicServerError::AlreadyJoined) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
