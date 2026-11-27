use communication::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_optional_client_auth_from_pem,
};
use communication::quic::{ClientConfig, ServerConfig};
use tls_fixtures::SelfSignedIdentity;

pub(super) const SERVER_NAME: &str = "localhost";

pub(super) struct TrustedTls {
    pub server: ServerConfig,
    pub service: ClientConfig,
    pub player: ClientConfig,
}

impl TrustedTls {
    pub fn generate() -> Self {
        let identity = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
        Self {
            server: server_config_with_optional_client_auth_from_pem(
                identity.certificate.as_bytes(),
                identity.private_key.as_bytes(),
                identity.certificate.as_bytes(),
            )
            .unwrap(),
            service: client_config_with_identity_from_pem(
                identity.certificate.as_bytes(),
                identity.certificate.as_bytes(),
                identity.private_key.as_bytes(),
            )
            .unwrap(),
            player: client_config_from_pem(identity.certificate.as_bytes()).unwrap(),
        }
    }
}
