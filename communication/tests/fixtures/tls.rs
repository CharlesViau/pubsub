use super::{INITIAL_FRAGMENT_BYTES, SERVER_NAME};
use crate::quic::tls::{client_config_from_pem, server_config_from_pem};
use crate::quic::{ClientConfig, ServerConfig, TransportConfig};
use std::sync::Arc;
use tls_fixtures::SelfSignedIdentity;

pub fn flow_controlled_tls() -> (ServerConfig, ClientConfig) {
    let SelfSignedIdentity {
        certificate,
        private_key,
    } = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let mut server =
        server_config_from_pem(certificate.as_bytes(), private_key.as_bytes()).unwrap();
    let mut client = client_config_from_pem(certificate.as_bytes()).unwrap();
    let mut limits = TransportConfig::default();
    let receive_window = u32::try_from(INITIAL_FRAGMENT_BYTES).unwrap().into();
    limits.stream_receive_window(receive_window);
    limits.receive_window(receive_window);
    limits.send_window(u64::try_from(INITIAL_FRAGMENT_BYTES).unwrap());
    let limits = Arc::new(limits);
    server.transport_config(limits.clone());
    client.transport_config(limits);
    (server, client)
}
