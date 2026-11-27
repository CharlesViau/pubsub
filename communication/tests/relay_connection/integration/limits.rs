use crate::fixtures::limits::*;
use crate::fixtures::scripted_server::a_scripted_server;
use communication::quic::{ConnectionLimitsError, MAX_RELIABLE_LANES};

#[tokio::test]
async fn a_client_grants_the_relay_one_delivery_stream_for_each_reliable_lane_and_no_more() {
    let server = a_scripted_server().build();
    let (client, mut peer) = server.connect().await;

    let granted = peer.delivery_streams_granted(MAX_RELIABLE_LANES + 1).await;
    drop(client);
    server.shutdown().await;

    assert_eq!(granted, MAX_RELIABLE_LANES);
}

#[tokio::test]
async fn a_client_without_a_certificate_grants_the_relay_the_same_delivery_streams() {
    let server = a_scripted_server().build();
    let (client, mut peer) = server.connect_with(server.player_config()).await;

    let granted = peer.delivery_streams_granted(MAX_RELIABLE_LANES + 1).await;
    drop(client);
    server.shutdown().await;

    assert_eq!(granted, MAX_RELIABLE_LANES);
}

#[tokio::test]
async fn a_client_grants_the_relay_no_two_way_stream() {
    let server = a_scripted_server().build();
    let (client, peer) = server.connect().await;

    let waits = peer.waits_for_a_two_way_stream().await;
    drop(client);
    server.shutdown().await;

    assert!(waits);
}

#[tokio::test]
async fn custom_connection_limits_replace_the_default_ones() {
    let server = a_scripted_server().build();
    let config = server
        .client_config()
        .with_connection_limits(limits_with_a_small_datagram_buffer())
        .unwrap();

    let (client, peer) = server.connect_with(config).await;
    let largest = peer.largest_datagram_bytes();
    drop(client);
    server.shutdown().await;

    assert!(matches!(largest, Some(bytes) if (1..=A_SMALL_DATAGRAM_BUFFER_BYTES).contains(&bytes)));
}

#[tokio::test]
async fn connection_limits_that_cannot_hold_the_largest_message_are_refused() {
    let server = a_scripted_server().build();
    let config = server.client_config();
    let largest_message = config.message_limits.max_message_bytes();

    let refusal = config
        .with_connection_limits(limits_with_a_receive_window_of(largest_message - 1))
        .err();
    server.shutdown().await;

    assert_eq!(
        refusal,
        Some(ConnectionLimitsError::ReceiveWindowTooSmall {
            configured: largest_message - 1,
            minimum: largest_message,
        })
    );
}
