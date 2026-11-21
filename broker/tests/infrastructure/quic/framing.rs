use crate::fixtures::payload::another_payload;
use crate::fixtures::protocol_handler::subscriptions::a_subscribe_request;
use crate::fixtures::protocol_handler::{
    a_publish_request, a_request_id, a_response_buffer, another_request_id, decode_response,
};
use crate::fixtures::quic::*;
use protocol::{Frame, Packet, PublishRejection, SubscriptionRejection};
use transport::quic::ConnectionError;

#[tokio::test]
async fn a_request_can_arrive_across_prefix_and_body_fragments() {
    let mut exchange = a_quic_exchange().build().await;
    let input = a_subscribe_request()
        .with_request_id(another_request_id())
        .build();
    let prefix_split = FRAME_PREFIX_BYTES - 1;
    let body_split = input.len() - 1;

    exchange.peer.send_fragment(&input[..prefix_split]).await;
    exchange
        .peer
        .send_fragment(&input[prefix_split..body_split])
        .await;
    exchange.peer.send_fragment(&input[body_split..]).await;
    let response = exchange.peer.reply().await;
    exchange.shutdown().await;

    assert_eq!(
        decode_response(&response).frame,
        Frame {
            request_id: another_request_id(),
            packet: Packet::SubscribeAccepted,
        }
    );
}

#[tokio::test]
async fn coalesced_requests_receive_separate_correlated_responses() {
    let mut exchange = a_quic_exchange().build().await;
    let input = [
        a_subscribe_request().build(),
        a_publish_request()
            .with_request_id(another_request_id())
            .build(),
    ]
    .concat();

    exchange.peer.send_fragment(&input).await;
    let first = exchange.peer.reply().await;
    let second = exchange.peer.reply().await;
    exchange.shutdown().await;

    assert_eq!(
        decode_response(&first).frame,
        Frame {
            request_id: a_request_id(),
            packet: Packet::SubscribeAccepted
        }
    );
    assert_eq!(
        decode_response(&second).frame,
        Frame {
            request_id: another_request_id(),
            packet: Packet::PublishAccepted
        }
    );
}

#[tokio::test]
async fn an_oversized_prefix_closes_without_waiting_for_the_body() {
    let mut exchange = a_quic_exchange().build().await;

    exchange
        .peer
        .send_fragment(&an_oversized_frame_prefix())
        .await;
    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn a_truncated_publication_is_not_dispatched_before_the_sender_is_closed() {
    let mut exchange = a_quic_exchange().build().await;
    let mut observer = exchange.another_peer().await;
    observer.request(&a_subscribe_request().build()).await;
    let mut truncated = a_publish_request().build();
    truncated.pop();
    let marker = a_publish_request().with_payload(another_payload()).build();

    exchange.peer.send_fragment(&truncated).await;
    exchange.peer.finish_requests();
    let reason = exchange.peer.closed().await;
    observer.request(&marker).await;
    let delivered = observer.delivery().await;
    observer.close().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(_)));
    assert!(
        matches!(decode_response(&delivered).frame.packet, Packet::Delivery(delivery) if delivery.payload == another_payload())
    );
}

#[tokio::test]
async fn a_response_packet_on_the_request_stream_closes_the_connection() {
    let mut exchange = a_quic_exchange().build().await;

    exchange.peer.send_fragment(&a_response_buffer()).await;
    let reason = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(reason, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn domain_rejections_leave_the_request_stream_usable() {
    let mut exchange = a_quic_exchange().build().await;
    let subscription = a_subscribe_request()
        .with_topic_id(an_unregistered_topic_id())
        .build();
    let publication = a_publish_request()
        .with_topic_id(an_unregistered_topic_id())
        .build();

    let subscription_reply = exchange.peer.request(&subscription).await;
    let publication_reply = exchange.peer.request(&publication).await;
    let accepted_reply = exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(
        decode_response(&subscription_reply).frame.packet,
        Packet::SubscribeRejected(SubscriptionRejection::TopicNotRegistered)
    );
    assert_eq!(
        decode_response(&publication_reply).frame.packet,
        Packet::PublishRejected(PublishRejection::TopicNotRegistered)
    );
    assert_eq!(
        decode_response(&accepted_reply).frame.packet,
        Packet::SubscribeAccepted
    );
}
