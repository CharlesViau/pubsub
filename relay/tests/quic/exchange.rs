use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::quic::*;
use crate::fixtures::request_handler::subscriptions::{
    a_subscribe_request, an_unsubscribe_request,
};
use crate::fixtures::request_handler::{a_publish_request, an_opaque_payload, decode_frame};
use crate::fixtures::topic::{a_topic_id, another_topic_id};
use protocol::{DecodedFrame, Delivery, Frame, Packet, Reliability, RequestId, TopicId};

#[tokio::test]
async fn subscribing_and_publishing_delivers_a_reliable_frame_over_quic() {
    let mut exchange = a_quic_exchange().build().await;
    let subscription = a_subscribe_request().build();
    let publication = a_publish_request()
        .with_payload(an_opaque_payload())
        .build();

    exchange.peer.request(&subscription).await;
    exchange.peer.request(&publication).await;
    let bytes = exchange.peer.delivery().await;
    let delivered = decode_frame(&bytes);
    exchange.shutdown().await;

    assert_eq!(
        delivered,
        DecodedFrame {
            frame: Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::Delivery(Delivery {
                    topic_id: TopicId(a_topic_id().0),
                    sender: protocol::ClientId(1), // the relay stamps the publishing connection
                    reliability: Reliability::Reliable,
                    payload: an_opaque_payload(),
                }),
            },
            consumed: bytes.len(),
        }
    );
}

#[tokio::test]
async fn one_publication_fans_out_to_both_subscribed_connections() {
    let mut exchange = a_quic_exchange().build().await;
    let mut other = exchange.another_peer().await;
    let subscription = a_subscribe_request().build();

    exchange.peer.request(&subscription).await;
    other.request(&subscription).await;
    exchange.peer.request(&a_publish_request().build()).await;
    let first = exchange.peer.delivery().await;
    let second = other.delivery().await;
    other.close().await;
    exchange.shutdown().await;

    assert_eq!(decode_frame(&first), decode_frame(&second));
    assert!(
        matches!(decode_frame(&first).frame.packet, Packet::Delivery(delivery)
        if delivery.topic_id == TopicId(a_topic_id().0) && delivery.payload == a_payload())
    );
}

#[tokio::test]
async fn each_connection_receives_only_its_subscribed_topic() {
    let mut exchange = a_quic_exchange().build().await;
    let mut other = exchange.another_peer().await;
    let other_subscription = a_subscribe_request()
        .with_topic_id(another_topic_id())
        .build();
    let other_publication = a_publish_request()
        .with_topic_id(another_topic_id())
        .with_payload(another_payload())
        .build();

    exchange.peer.request(&a_subscribe_request().build()).await;
    other.request(&other_subscription).await;
    exchange.peer.request(&other_publication).await;
    other.request(&a_publish_request().build()).await;
    let first = exchange.peer.delivery().await;
    let second = other.delivery().await;
    other.close().await;
    exchange.shutdown().await;

    assert!(
        matches!(decode_frame(&first).frame.packet, Packet::Delivery(delivery)
        if delivery.topic_id == TopicId(a_topic_id().0) && delivery.payload == a_payload())
    );
    assert!(
        matches!(decode_frame(&second).frame.packet, Packet::Delivery(delivery)
        if delivery.topic_id == TopicId(another_topic_id().0) && delivery.payload == another_payload())
    );
}

#[tokio::test]
async fn unsubscribing_skips_that_topic_before_the_next_subscribed_delivery() {
    let mut exchange = a_quic_exchange().build().await;
    let retained_subscription = a_subscribe_request()
        .with_topic_id(another_topic_id())
        .build();
    let marker = a_publish_request()
        .with_topic_id(another_topic_id())
        .with_payload(another_payload())
        .build();

    exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.peer.request(&retained_subscription).await;
    exchange
        .peer
        .request(&an_unsubscribe_request().build())
        .await;
    exchange.peer.request(&a_publish_request().build()).await;
    exchange.peer.request(&marker).await;
    let delivered = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert!(
        matches!(decode_frame(&delivered).frame.packet, Packet::Delivery(delivery)
        if delivery.topic_id == TopicId(another_topic_id().0) && delivery.payload == another_payload())
    );
}

#[tokio::test]
async fn successive_publications_arrive_in_order_on_the_same_delivery_stream() {
    let mut exchange = a_quic_exchange().build().await;
    let second_publication = a_publish_request().with_payload(another_payload()).build();

    exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.peer.request(&a_publish_request().build()).await;
    exchange.peer.request(&second_publication).await;
    let first = exchange.peer.delivery().await;
    let second = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert!(
        matches!(decode_frame(&first).frame.packet, Packet::Delivery(delivery) if delivery.payload == a_payload())
    );
    assert!(
        matches!(decode_frame(&second).frame.packet, Packet::Delivery(delivery) if delivery.payload == another_payload())
    );
}

#[tokio::test]
async fn queued_mixed_deliveries_preserve_reliable_order_and_datagram_payload() {
    let mut exchange = a_quic_exchange_with_queued_mixed_deliveries().await;

    exchange.peer.allow_delivery_stream();
    let reliable = [
        exchange.peer.delivery().await,
        exchange.peer.delivery().await,
        exchange.peer.delivery().await,
        exchange.peer.delivery().await,
    ];
    let datagram = exchange.peer.datagram().await;
    exchange.shutdown().await;
    let delivered = reliable
        .iter()
        .map(|bytes| decode_frame(bytes).frame.packet)
        .collect::<Vec<_>>();
    let expected = [
        a_payload(),
        another_payload(),
        a_payload(),
        another_payload(),
    ]
    .map(|payload| {
        Packet::Delivery(Delivery {
            topic_id: TopicId(a_topic_id().0),
            sender: protocol::ClientId(1), // the relay stamps the publishing connection
            reliability: Reliability::Reliable,
            payload,
        })
    });

    assert_eq!(delivered, expected);
    assert!(
        matches!(decode_frame(&datagram).frame.packet, Packet::Delivery(delivery)
        if delivery.payload == an_opaque_payload() && delivery.reliability == Reliability::Unreliable)
    );
}
