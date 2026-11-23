use crate::fixtures::quic::*;
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;
use crate::fixtures::request_handler::{a_publish_request, an_opaque_payload, decode_frame};
use crate::fixtures::topic::a_topic_id;
use protocol::{DecodedFrame, Delivery, Frame, Packet, Reliability, RequestId, TopicId};

#[tokio::test]
async fn an_unreliable_publication_is_delivered_as_one_complete_datagram() {
    let mut exchange = a_quic_exchange().build().await;
    let input = a_publish_request()
        .with_reliability(Reliability::Unreliable)
        .with_payload(an_opaque_payload())
        .build();

    exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.peer.request(&input).await;
    let bytes = exchange.peer.datagram().await;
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
                    reliability: Reliability::Unreliable,
                    payload: an_opaque_payload(),
                }),
            },
            consumed: bytes.len(),
        }
    );
}

#[tokio::test]
async fn unsupported_datagram_delivery_is_skipped_without_closing_the_connection() {
    let mut exchange = a_quic_exchange().without_datagrams().build().await;
    let input = a_publish_request()
        .with_reliability(Reliability::Unreliable)
        .build();
    let marker = a_publish_request().with_payload(another_payload()).build();

    exchange.peer.request(&a_subscribe_request().build()).await;
    let accepted = exchange.peer.request(&input).await;
    exchange.peer.request(&marker).await;
    let delivered = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&accepted).frame.packet,
        Packet::PublishAccepted
    );
    assert!(
        matches!(decode_frame(&delivered).frame.packet, Packet::Delivery(delivery)
        if delivery.payload == another_payload() && delivery.reliability == Reliability::Reliable)
    );
}

#[tokio::test]
async fn an_oversized_datagram_delivery_is_skipped_without_closing_the_connection() {
    let mut exchange = a_quic_exchange()
        .with_datagram_receive_buffer_bytes(SMALL_DATAGRAM_RECEIVE_BUFFER_BYTES)
        .build()
        .await;
    let payload = vec![0_u8; SMALL_DATAGRAM_RECEIVE_BUFFER_BYTES + 1];
    let input = a_publish_request()
        .with_reliability(Reliability::Unreliable)
        .with_payload(&payload)
        .build();
    let marker = a_publish_request().with_payload(another_payload()).build();

    exchange.peer.request(&a_subscribe_request().build()).await;
    let accepted = exchange.peer.request(&input).await;
    exchange.peer.request(&marker).await;
    let delivered = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&accepted).frame.packet,
        Packet::PublishAccepted
    );
    assert!(
        matches!(decode_frame(&delivered).frame.packet, Packet::Delivery(delivery)
        if delivery.payload == another_payload() && delivery.reliability == Reliability::Reliable)
    );
}
use crate::fixtures::payload::another_payload;
