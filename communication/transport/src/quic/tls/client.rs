use super::{TlsConfigError, pem};
use quinn::crypto::rustls::QuicClientConfig;
use quinn::{ClientConfig, rustls};
use std::sync::Arc;

pub fn client_config_from_pem(
    trusted_certificates: &[u8],
    application_protocol: &[u8],
) -> Result<ClientConfig, TlsConfigError> {
    let rustls_config = client_builder(trusted_certificates)?.with_no_client_auth();
    into_quic_config(rustls_config, application_protocol)
}

pub fn client_config_with_identity_from_pem(
    trusted_certificates: &[u8],
    certificate_chain: &[u8],
    private_key: &[u8],
    application_protocol: &[u8],
) -> Result<ClientConfig, TlsConfigError> {
    let certificates = pem::parse_certificate_chain(certificate_chain)?;
    let key = pem::parse_private_key(private_key)?;
    let rustls_config = client_builder(trusted_certificates)?
        .with_client_auth_cert(certificates, key)
        .map_err(TlsConfigError::InvalidIdentity)?;
    into_quic_config(rustls_config, application_protocol)
}

fn client_builder(
    trusted_certificates: &[u8],
) -> Result<
    rustls::ConfigBuilder<rustls::ClientConfig, rustls::client::WantsClientCert>,
    TlsConfigError,
> {
    let roots = pem::parse_trust_roots(trusted_certificates)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(TlsConfigError::InvalidConfiguration)?
        .with_root_certificates(roots))
}

fn into_quic_config(
    mut rustls_config: rustls::ClientConfig,
    application_protocol: &[u8],
) -> Result<ClientConfig, TlsConfigError> {
    rustls_config.alpn_protocols = vec![application_protocol.to_vec()];
    let crypto_config = QuicClientConfig::try_from(rustls_config)
        .map_err(|_| TlsConfigError::UnsupportedCryptography)?;
    Ok(ClientConfig::new(Arc::new(crypto_config)))
}
