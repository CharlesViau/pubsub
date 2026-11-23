use crate::fixtures::*;
use communication::{RelayConnection, RelayConnectionConfig};

const UNMATCHED_SERVER_NAME: &str = "another.example";

#[tokio::test]
async fn an_untrusted_server_certificate_prevents_connection() {
    let server = a_test_server().build();
    let untrusted = untrusted_anonymous_client_tls();
    let config = RelayConnectionConfig::new(server.address(), SERVER_NAME, untrusted);

    let connected = within_timeout(RelayConnection::connect(config)).await;
    server.shutdown().await;

    assert!(connected.is_err());
}

#[tokio::test]
async fn a_certificate_for_another_hostname_prevents_connection() {
    let server = a_test_server().build();
    let config = server.client_config_for_name(UNMATCHED_SERVER_NAME);

    let connected = within_timeout(RelayConnection::connect(config)).await;
    server.shutdown().await;

    assert!(connected.is_err());
}
