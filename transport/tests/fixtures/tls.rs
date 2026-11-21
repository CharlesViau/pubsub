use super::{INITIAL_FRAGMENT_BYTES, SERVER_NAME};
use std::sync::Arc;
use transport::quic::tls::{client_config_from_pem, server_config_from_pem};
use transport::quic::{ClientConfig, ServerConfig, TransportConfig};

pub fn flow_controlled_tls() -> (ServerConfig, ClientConfig) {
    let generated = rcgen::generate_simple_self_signed(vec![SERVER_NAME.into()]).unwrap();
    let certificate = generated.cert.pem();
    let key = generated.signing_key.serialize_pem();
    let mut server = server_config_from_pem(certificate.as_bytes(), key.as_bytes()).unwrap();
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
