use super::limits::with_default_client_limits;
use super::{ClientConfig, ServerConfig};
use protocol::APPLICATION_PROTOCOL;
use transport::quic::tls;

pub use tls::{TlsConfigError, peer_has_certificate};

/// The configuration of a client that proves nothing about itself, with the
/// default connection limits.
pub fn client_config_from_pem(trusted_certificates: &[u8]) -> Result<ClientConfig, TlsConfigError> {
    tls::client_config_from_pem(trusted_certificates, APPLICATION_PROTOCOL)
        .map(with_default_client_limits)
}

/// The configuration of a client that presents a certificate, with the
/// default connection limits.
pub fn client_config_with_identity_from_pem(
    trusted_certificates: &[u8],
    certificate_chain: &[u8],
    private_key: &[u8],
) -> Result<ClientConfig, TlsConfigError> {
    tls::client_config_with_identity_from_pem(
        trusted_certificates,
        certificate_chain,
        private_key,
        APPLICATION_PROTOCOL,
    )
    .map(with_default_client_limits)
}

/// A server that asks no client for a certificate.
pub fn server_config_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    tls::server_config_from_pem(certificate_chain, private_key, APPLICATION_PROTOCOL)
}

/// A server that verifies the certificate of the clients that present one,
/// and still accepts those that present none: services come with a
/// certificate, players without.
pub fn server_config_with_optional_client_auth_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
    trusted_client_certificates: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    tls::server_config_with_optional_client_auth_from_pem(
        certificate_chain,
        private_key,
        trusted_client_certificates,
        APPLICATION_PROTOCOL,
    )
}
