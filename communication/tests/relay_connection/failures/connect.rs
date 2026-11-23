use crate::fixtures::scripted_server::{CONNECT_TIMEOUT, a_scripted_server};
use crate::fixtures::within_timeout;
use communication::quic::ConnectionError;
use communication::{ConnectError, RelayConnection};

#[tokio::test]
async fn timing_out_while_opening_requests_closes_the_established_connection() {
    let server = a_scripted_server().without_request_streams().build();
    let mut config = server.client_config();
    config.connect_timeout = CONNECT_TIMEOUT;

    let (connection, peer) =
        within_timeout(async { tokio::join!(RelayConnection::connect(config), server.accept()) })
            .await;
    let closure = peer.closed().await;
    server.shutdown().await;

    assert!(matches!(connection, Err(ConnectError::TimedOut)));
    assert!(matches!(closure, ConnectionError::ApplicationClosed(_)));
}
