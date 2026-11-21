use super::{TlsConfigError, pem};
use protocol::APPLICATION_PROTOCOL;
use quinn::crypto::rustls::QuicClientConfig;
use quinn::{ClientConfig, rustls};
use std::sync::Arc;

pub fn client_config_from_pem(trusted_certificates: &[u8]) -> Result<ClientConfig, TlsConfigError> {
    let roots = pem::parse_trust_roots(trusted_certificates)?;
    let tls = configure_tls(roots)?;
    into_quic_config(tls)
}

fn configure_tls(roots: rustls::RootCertStore) -> Result<rustls::ClientConfig, TlsConfigError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(TlsConfigError::InvalidConfiguration)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![APPLICATION_PROTOCOL.to_vec()];
    Ok(tls)
}

fn into_quic_config(tls: rustls::ClientConfig) -> Result<ClientConfig, TlsConfigError> {
    let crypto =
        QuicClientConfig::try_from(tls).map_err(|_| TlsConfigError::UnsupportedCryptography)?;
    Ok(ClientConfig::new(Arc::new(crypto)))
}
