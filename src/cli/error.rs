use ::relay::QuicServerError;
use communication::quic::tls::TlsConfigError;
use oidc::OidcConfigurationError;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub(crate) enum ServerError {
    #[error("could not read the settings in {file}: {0}", file = super::environment::FILE)]
    SettingsFile(#[source] dotenvy::Error),
    #[error("could not configure authentication: {0}")]
    Authentication(#[from] OidcConfigurationError),
    #[error("could not read {path}: {source}")]
    ReadIdentity { path: PathBuf, source: io::Error },
    #[error("invalid TLS identity: {0}")]
    Tls(#[from] TlsConfigError),
    #[error("could not start Tokio: {0}")]
    Runtime(io::Error),
    #[error("could not listen on {address}: {source}")]
    Listen {
        address: SocketAddr,
        source: QuicServerError,
    },
    #[error("server failed: {0}")]
    Server(#[from] QuicServerError),
    #[error("could not wait for the shutdown signal: {0}")]
    Signal(io::Error),
    #[error("server shutdown exceeded {0:?}")]
    ShutdownTimedOut(Duration),
}
