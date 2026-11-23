use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::request_handler::outbound::*;
use crate::fixtures::request_handler::{a_publish_request, an_opaque_payload, decode_frame};
use crate::fixtures::topic::a_topic_id;
use protocol::{DecodedFrame, Delivery, Frame, Packet, Reliability, RequestId, TopicId};

#[tokio::test]
async fn an_encoded_publication_reaches_its_subscriber_as_an_encoded_delivery() {
    let exchange = a_delivery_exchange().build().await;
    let input = a_publish_request()
        .with_reliability(Reliability::Unreliable)
        .with_payload(an_opaque_payload())
        .build();
    let encoder = a_delivery_encoder();
    let mut output = Vec::new();

    exchange.publish(&input).await;
    let message = exchange.take_next_message(a_client_id()).await.unwrap();
    encoder.encode_into(&message, &mut output).unwrap();
    let decoded = decode_frame(&output);
    exchange.stop().await;

    assert_eq!(
        decoded,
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
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn only_the_client_selected_by_the_subscription_handler_has_a_delivery() {
    let exchange = a_delivery_exchange()
        .with_client_id(another_client_id())
        .build()
        .await;
    let input = a_publish_request().build();

    exchange.publish(&input).await;
    let excluded = exchange.take_next_message(a_client_id()).await;
    let received = exchange.take_next_message(another_client_id()).await;
    exchange.stop().await;

    assert!(excluded.is_none());
    assert!(matches!(received, Some(message) if message.payload == a_payload()));
}

#[tokio::test]
async fn an_encoded_unsubscribe_prevents_future_mailbox_deliveries() {
    let exchange = a_delivery_exchange().build().await;
    let input = a_publish_request().build();

    exchange.unsubscribe().await;
    exchange.publish(&input).await;
    let received = exchange.take_next_message(a_client_id()).await;
    exchange.stop().await;

    assert!(received.is_none());
}

#[tokio::test]
async fn mailbox_retrieval_encodes_each_publication_once_in_order() {
    let exchange = a_delivery_exchange().build().await;
    let first_request = a_publish_request().build();
    let second_request = a_publish_request().with_payload(another_payload()).build();
    let encoder = a_delivery_encoder();
    let mut output = Vec::new();

    exchange.publish(&first_request).await;
    exchange.publish(&second_request).await;
    let first = exchange.take_next_message(a_client_id()).await.unwrap();
    let second = exchange.take_next_message(a_client_id()).await.unwrap();
    let next = exchange.take_next_message(a_client_id()).await;
    encoder.encode_into(&first, &mut output).unwrap();
    encoder.encode_into(&second, &mut output).unwrap();
    let first_frame = decode_frame(&output);
    let second_frame = decode_frame(&output[first_frame.consumed..]);
    exchange.stop().await;

    assert!(
        matches!(first_frame.frame.packet, Packet::Delivery(delivery) if delivery.payload == a_payload())
    );
    assert!(
        matches!(second_frame.frame.packet, Packet::Delivery(delivery) if delivery.payload == another_payload())
    );
    assert_eq!(first_frame.consumed + second_frame.consumed, output.len());
    assert!(next.is_none());
}
