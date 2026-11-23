use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::quic::*;
use crate::fixtures::request_handler::subscriptions::{
    a_subscribe_request, an_unsubscribe_request,
};
use crate::fixtures::request_handler::{a_publish_request, decode_frame};
use protocol::{Packet, Reliability};

const MAILBOX_CAPACITY: usize = 1;
const IN_FLIGHT_DELIVERIES: usize = 1;
const OVERFLOW_PUBLICATIONS: usize = MAILBOX_CAPACITY + IN_FLIGHT_DELIVERIES + 1;

#[tokio::test]
async fn unreliable_overflow_keeps_the_session_and_earlier_reliable_delivery() {
    let mut exchange = a_quic_exchange()
        .with_single_message_mailboxes()
        .without_delivery_stream_credit()
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.peer.request(&a_publish_request().build()).await;
    let unreliable = a_publish_request()
        .with_reliability(Reliability::Unreliable)
        .with_payload(another_payload())
        .build();

    for _ in 0..OVERFLOW_PUBLICATIONS {
        exchange.peer.request(&unreliable).await;
    }
    let reply = exchange
        .peer
        .request(&an_unsubscribe_request().build())
        .await;
    exchange.peer.allow_delivery_stream();
    let delivered = exchange.peer.delivery().await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::UnsubscribeAccepted
    );
    assert!(
        matches!(decode_frame(&delivered).frame.packet, Packet::Delivery(delivery)
        if delivery.reliability == Reliability::Reliable && delivery.payload == a_payload())
    );
}
