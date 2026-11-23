use super::super::QuicTrafficObserver;
use super::fixtures::*;
use broker::commands::{CaptureClientConnections, ConnectClient, Disconnect};

#[tokio::test]
async fn traffic_observation_keeps_removed_connections_and_excludes_later_clients() {
    let captured = a_connection_pair().await;
    let later = a_connection_pair().await;
    let (handle, task) = a_paused_broker().with_connection(&captured).build();
    let running = tokio::spawn(task.run());
    let observer = QuicTrafficObserver::new(request(&handle, CaptureClientConnections).await);
    let connection = captured.server.clone();

    request(
        &handle,
        Disconnect {
            client_id: a_client_id(),
        },
    )
    .await;
    let after_removal = observer.snapshot();
    let connected = request(
        &handle,
        ConnectClient {
            client: later.connected_client(a_full_client_id(), capacity_for_two()),
        },
    )
    .await;
    drop(handle);
    complete(running).await.unwrap();
    captured.close().await;
    later.close().await;
    let expected = connection.stats().udp_tx;
    let observed = observer.snapshot();

    assert!(connected);
    assert_eq!(after_removal.connections, 1);
    assert_eq!(observed.connections, 1);
    assert_eq!(observed.udp_bytes_sent, expected.bytes);
    assert_eq!(observed.udp_datagrams_sent, expected.datagrams);
}
