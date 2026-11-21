use super::SERVER_NAME;
use transport::quic::tls::{client_config_from_pem, server_config_from_pem};
use transport::quic::{ClientConfig, ServerConfig};

pub struct TrustedTls {
    pub server: ServerConfig,
    pub client: ClientConfig,
}

pub fn trusted_tls() -> TrustedTls {
    let generated = rcgen::generate_simple_self_signed(vec![SERVER_NAME.into()]).unwrap();
    let certificate = generated.cert.pem();
    let key = generated.signing_key.serialize_pem();
    let server = server_config_from_pem(certificate.as_bytes(), key.as_bytes()).unwrap();
    let client = client_config_from_pem(certificate.as_bytes()).unwrap();
    TrustedTls { server, client }
}
