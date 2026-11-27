use super::{TlsConfigError, pem};
use quinn::crypto::rustls::QuicServerConfig;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use quinn::rustls::server::{WebPkiClientVerifier, danger::ClientCertVerifier};
use quinn::{ServerConfig, rustls};
use std::sync::Arc;

/// A server that asks no client for a certificate.
pub fn server_config_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
    application_protocol: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    configure_server(
        certificate_chain,
        private_key,
        WebPkiClientVerifier::no_client_auth(),
        application_protocol,
    )
}

/// A server that verifies the certificate of the clients that present one,
/// and still accepts those that present none.
///
/// A certificate that is not signed by `trusted_client_certificates` refuses
/// the connection. [`peer_has_certificate`](super::peer_has_certificate)
/// tells the two kinds of accepted client apart.
pub fn server_config_with_optional_client_auth_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
    trusted_client_certificates: &[u8],
    application_protocol: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    let roots = pem::parse_trust_roots(trusted_client_certificates)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
        .allow_unauthenticated()
        .build()
        .map_err(TlsConfigError::InvalidClientVerifier)?;
    configure_server(
        certificate_chain,
        private_key,
        verifier,
        application_protocol,
    )
}

fn configure_server(
    certificate_chain: &[u8],
    private_key: &[u8],
    client_verifier: Arc<dyn ClientCertVerifier>,
    application_protocol: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    let certificates = pem::parse_certificate_chain(certificate_chain)?;
    let key = pem::parse_private_key(private_key)?;
    let rustls_config = configure_tls(certificates, key, client_verifier, application_protocol)?;
    into_quic_config(rustls_config)
}

fn configure_tls(
    certificates: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    client_verifier: Arc<dyn ClientCertVerifier>,
    application_protocol: &[u8],
) -> Result<rustls::ServerConfig, TlsConfigError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut rustls_config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(TlsConfigError::InvalidConfiguration)?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certificates, key)
        .map_err(TlsConfigError::InvalidIdentity)?;
    rustls_config.alpn_protocols = vec![application_protocol.to_vec()];
    Ok(rustls_config)
}

fn into_quic_config(rustls_config: rustls::ServerConfig) -> Result<ServerConfig, TlsConfigError> {
    let crypto_config = QuicServerConfig::try_from(rustls_config)
        .map_err(|_| TlsConfigError::UnsupportedCryptography)?;
    Ok(ServerConfig::with_crypto(Arc::new(crypto_config)))
}
