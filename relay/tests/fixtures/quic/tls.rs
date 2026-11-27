use super::SERVER_NAME;
use communication::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_optional_client_auth_from_pem,
};
use communication::quic::{ClientConfig, ServerConfig};

pub struct TrustedTls {
    pub server: ServerConfig,
    pub client: ClientConfig,
    pub player: ClientConfig,
}

pub fn trusted_tls(authenticate_client: bool) -> TrustedTls {
    let generated = tls_fixtures::SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let certificate = generated.certificate;
    let key = generated.private_key;
    let server = server_config_with_optional_client_auth_from_pem(
        certificate.as_bytes(),
        key.as_bytes(),
        certificate.as_bytes(),
    )
    .unwrap();
    let player = client_config_from_pem(certificate.as_bytes()).unwrap();
    let client = if authenticate_client {
        client_config_with_identity_from_pem(
            certificate.as_bytes(),
            certificate.as_bytes(),
            key.as_bytes(),
        )
        .unwrap()
    } else {
        player.clone()
    };
    TrustedTls {
        server,
        client,
        player,
    }
}
