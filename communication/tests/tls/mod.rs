use crate::tests::fixtures::application_tls::{client_facade_connects, server_facade_connects};

#[tokio::test]
async fn the_client_tls_facade_negotiates_the_application_protocol_with_a_raw_server() {
    let connected = client_facade_connects().await;

    assert!(connected);
}

#[tokio::test]
async fn the_server_tls_facade_negotiates_the_application_protocol_with_a_raw_client() {
    let connected = server_facade_connects().await;

    assert!(connected);
}
