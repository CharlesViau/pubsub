use super::{ClientConfig, ServerConfig};
use protocol::APPLICATION_PROTOCOL;
use transport::quic::tls;

pub use tls::{TlsConfigError, peer_has_certificate};

pub fn client_config_from_pem(trusted_certificates: &[u8]) -> Result<ClientConfig, TlsConfigError> {
    tls::client_config_from_pem(trusted_certificates, APPLICATION_PROTOCOL)
}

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
}

pub fn server_config_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    tls::server_config_from_pem(certificate_chain, private_key, APPLICATION_PROTOCOL)
}

pub fn server_config_with_client_auth_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
    trusted_client_certificates: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    tls::server_config_with_client_auth_from_pem(
        certificate_chain,
        private_key,
        trusted_client_certificates,
        APPLICATION_PROTOCOL,
    )
}
