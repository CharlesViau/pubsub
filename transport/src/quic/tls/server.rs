use super::{TlsConfigError, pem};
use protocol::APPLICATION_PROTOCOL;
use quinn::crypto::rustls::QuicServerConfig;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use quinn::{ServerConfig, rustls};
use std::sync::Arc;

pub fn server_config_from_pem(
    certificate_chain: &[u8],
    private_key: &[u8],
) -> Result<ServerConfig, TlsConfigError> {
    let certificates = pem::parse_certificate_chain(certificate_chain)?;
    let key = pem::parse_private_key(private_key)?;
    let tls = configure_tls(certificates, key)?;
    into_quic_config(tls)
}

fn configure_tls(
    certificates: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<rustls::ServerConfig, TlsConfigError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(TlsConfigError::InvalidConfiguration)?
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .map_err(TlsConfigError::InvalidIdentity)?;
    tls.alpn_protocols = vec![APPLICATION_PROTOCOL.to_vec()];
    Ok(tls)
}

fn into_quic_config(tls: rustls::ServerConfig) -> Result<ServerConfig, TlsConfigError> {
    let crypto =
        QuicServerConfig::try_from(tls).map_err(|_| TlsConfigError::UnsupportedCryptography)?;
    Ok(ServerConfig::with_crypto(Arc::new(crypto)))
}
