mod authentication_setup;
mod command;
mod error;
mod options;

pub(crate) use error::ServerError;
pub(crate) use options::ServerOptions;

use ::relay::{QuicServer, QuicServerError};
use communication::quic;
use communication::quic::tls::{server_config_from_pem, server_config_with_client_auth_from_pem};
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

pub(crate) fn run() -> ExitCode {
    let options =
        ServerOptions::try_parse_from(std::env::args_os()).unwrap_or_else(|error| error.exit());
    match start(options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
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
        Some(path) => Ok(server_config_with_client_auth_from_pem(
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
    serve_until(server, tokio::signal::ctrl_c(), options.shutdown_timeout).await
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
