use super::EXPECTED_APPLICATION_PROTOCOL;
use quinn::crypto::rustls::QuicClientConfig;
use std::sync::Arc;
use transport::quic::rustls::pki_types::{CertificateDer, pem::PemObject};
use transport::quic::tls::client_config_from_pem;
use transport::quic::{ClientConfig, rustls};

pub(super) fn client_config(roots: &[u8], protocols: Option<Vec<Vec<u8>>>) -> ClientConfig {
    match protocols {
        Some(protocols) => client_with_protocols(roots, protocols),
        None => client_config_from_pem(roots, EXPECTED_APPLICATION_PROTOCOL).unwrap(),
    }
}

fn client_with_protocols(roots: &[u8], protocols: Vec<Vec<u8>>) -> ClientConfig {
    let mut crypto = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(trust_roots(roots))
    .with_no_client_auth();
    crypto.alpn_protocols = protocols;
    ClientConfig::new(Arc::new(QuicClientConfig::try_from(crypto).unwrap()))
}

fn trust_roots(pem: &[u8]) -> rustls::RootCertStore {
    let mut trust = rustls::RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(pem) {
        trust.add(certificate.unwrap()).unwrap();
    }
    trust
}
