use crate::fixtures::payload::a_payload;
use crate::fixtures::quic::*;
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;
use crate::fixtures::request_handler::{a_publish_request, decode_frame};
use communication::quic::ConnectionError;
use protocol::Packet;

#[tokio::test]
async fn the_player_authentication_deadline_includes_waiting_for_a_visible_request_stream() {
    let exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;

    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(close)
        if String::from_utf8_lossy(&close.reason).contains("first request")));
}

#[tokio::test]
async fn the_first_request_deadline_includes_completing_its_partial_frame() {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;
    let request = a_subscribe_request().build();

    exchange
        .peer
        .send_fragment(&request[..FRAME_PREFIX_BYTES - 1])
        .await;
    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(close)
        if String::from_utf8_lossy(&close.reason).contains("first request")));
}

#[tokio::test]
async fn a_subsequent_partial_prefix_has_a_completion_deadline() {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    let request = a_publish_request().build();

    exchange
        .peer
        .send_fragment(&request[..FRAME_PREFIX_BYTES - 1])
        .await;
    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(close)
        if String::from_utf8_lossy(&close.reason).contains("request frame")));
}

#[tokio::test]
async fn a_subsequent_partial_body_has_a_completion_deadline() {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    let request = a_publish_request().build();

    exchange
        .peer
        .send_fragment(&request[..request.len() - 1])
        .await;
    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(close)
        if String::from_utf8_lossy(&close.reason).contains("request frame")));
}

#[tokio::test]
async fn an_idle_subscriber_can_publish_after_the_frame_completion_budget_passes() {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;

    let expired = exchange.wait_for_an_idle_player_to_expire().await;
    let reply = exchange.peer.request(&a_publish_request().build()).await;
    let delivered = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert!(matches!(expired, ConnectionError::ApplicationClosed(close)
        if String::from_utf8_lossy(&close.reason).contains("first request")));
    assert_eq!(decode_frame(&reply).frame.packet, Packet::PublishAccepted);
    assert!(
        matches!(decode_frame(&delivered).frame.packet, Packet::Delivery(delivery)
        if delivery.payload == a_payload())
    );
}

#[tokio::test]
async fn a_subscriber_that_finished_requests_still_receives_after_deadlines_pass() {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;
    exchange
        .peer
        .send_fragment(&a_subscribe_request().build())
        .await;
    exchange.peer.finish_requests();
    let reply = exchange.peer.reply().await;

    let expired = exchange.wait_for_an_idle_player_to_expire().await;
    let mut publisher = exchange.another_peer().await;
    publisher.request(&a_publish_request().build()).await;
    let delivered = exchange.peer.delivery().await;
    publisher.close().await;
    exchange.shutdown().await;

    assert!(matches!(expired, ConnectionError::ApplicationClosed(close)
        if String::from_utf8_lossy(&close.reason).contains("first request")));
    assert_eq!(decode_frame(&reply).frame.packet, Packet::SubscribeAccepted);
    assert!(
        matches!(decode_frame(&delivered).frame.packet, Packet::Delivery(delivery)
        if delivery.payload == a_payload())
    );
}

#[tokio::test]
async fn finishing_an_empty_request_stream_does_not_leave_an_idle_session() {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;

    exchange.peer.finish_requests();
    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(_)));
}
