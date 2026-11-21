use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::protocol_handler::subscriptions::a_subscribe_request;
use crate::fixtures::protocol_handler::{a_publish_request, a_request_id, decode_response};
use crate::fixtures::quic::*;
use crate::fixtures::topic::a_topic_id;
use protocol::{Frame, Packet};

#[tokio::test]
async fn shutdown_completes_with_an_idle_connection_and_preserves_registered_topics() {
    let exchange = a_quic_exchange().build().await;

    let mut stopped = exchange.shutdown().await;
    stopped.publish(a_message().build()).unwrap();
    let report = stopped
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
}

#[tokio::test]
async fn disconnected_subscribers_are_cleaned_up_without_stopping_another_connection() {
    let mut exchange = a_quic_exchange().build().await;
    let mut other = exchange.another_peer().await;
    let subscription = a_subscribe_request().build();
    exchange.peer.request(&subscription).await;
    other.request(&subscription).await;

    other.close().await;
    exchange.peer.request(&a_publish_request().build()).await;
    let delivered = exchange.peer.delivery().await;
    let mut stopped = exchange.shutdown().await;
    stopped.publish(a_message().build()).unwrap();
    let report = stopped
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert!(
        matches!(decode_response(&delivered).frame.packet, Packet::Delivery(delivery) if delivery.payload == a_payload())
    );
    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
}

#[tokio::test]
async fn a_full_connection_limit_refuses_another_peer_without_interrupting_the_first() {
    let mut exchange = a_quic_exchange().with_single_connection().build().await;
    exchange.peer.request(&a_subscribe_request().build()).await;

    let refused = exchange.try_another_peer().await;
    exchange.peer.request(&a_publish_request().build()).await;
    let delivered = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert!(refused.is_err());
    assert!(
        matches!(decode_response(&delivered).frame.packet, Packet::Delivery(delivery) if delivery.payload == a_payload())
    );
}

#[tokio::test]
async fn finishing_requests_preserves_the_final_reply_and_later_deliveries() {
    let mut exchange = a_quic_exchange().build().await;
    let mut publisher = exchange.another_peer().await;
    let subscription = a_subscribe_request().build();

    exchange.peer.send_fragment(&subscription).await;
    exchange.peer.finish_requests();
    let reply = exchange.peer.reply().await;
    publisher.request(&a_publish_request().build()).await;
    let delivered = exchange.peer.delivery().await;
    publisher.close().await;
    exchange.shutdown().await;

    assert_eq!(
        decode_response(&reply).frame,
        Frame {
            request_id: a_request_id(),
            packet: Packet::SubscribeAccepted
        }
    );
    assert!(
        matches!(decode_response(&delivered).frame.packet, Packet::Delivery(delivery) if delivery.payload == a_payload())
    );
}

#[tokio::test]
async fn shutdown_completes_when_delivery_stream_credit_is_unavailable() {
    let mut exchange = a_quic_exchange()
        .without_delivery_stream_credit()
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.peer.request(&a_publish_request().build()).await;

    let mut stopped = exchange.shutdown().await;
    stopped.publish(a_message().build()).unwrap();
    let report = stopped
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
}
