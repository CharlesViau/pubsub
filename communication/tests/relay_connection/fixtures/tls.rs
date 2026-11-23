use super::SERVER_NAME;
use communication::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_client_auth_from_pem,
};
use communication::quic::{ClientConfig, ServerConfig};
use tls_fixtures::SelfSignedIdentity;

pub fn trusted_tls() -> (ServerConfig, ClientConfig) {
    let identity = TrustedTls::generate();
    (identity.server, identity.service)
}

pub fn untrusted_anonymous_client_tls() -> ClientConfig {
    let identity = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    client_config_from_pem(identity.certificate.as_bytes()).unwrap()
}

pub(super) struct TrustedTls {
    pub server: ServerConfig,
    pub service: ClientConfig,
    pub player: ClientConfig,
}

impl TrustedTls {
    pub fn generate() -> Self {
        let SelfSignedIdentity {
            certificate,
            private_key,
        } = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
        let server = server_config_with_client_auth_from_pem(
            certificate.as_bytes(),
            private_key.as_bytes(),
            certificate.as_bytes(),
        )
        .unwrap();
        let client = client_config_with_identity_from_pem(
            certificate.as_bytes(),
            certificate.as_bytes(),
            private_key.as_bytes(),
        )
        .unwrap();
        Self {
            server,
            service: client,
            player: client_config_from_pem(certificate.as_bytes()).unwrap(),
        }
    }
}
