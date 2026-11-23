use crate::fixtures::*;
use communication::MessageLimits;
use communication::{RelayConnection, RequestError};
use protocol::{PublishRejection, Reliability, SubscriptionRejection};
use std::num::NonZeroUsize;

const SMALL_FRAME_LIMIT_BYTES: usize = 32;

#[tokio::test]
async fn two_clients_exchange_quantized_and_raw_fallback_payloads() {
    let server = a_test_server().build();
    let mut subscriber = server.connect().await;
    let mut publisher = server.connect().await;
    let fallback = a_fallback_codec();
    let values = [QUANTIZED_SAMPLE, RAW_SAMPLE];
    let payloads = values.map(|value| fallback.encode(value).unwrap());

    subscriber.subscribe(a_topic_id()).await.unwrap();
    publisher
        .publish(a_topic_id(), payloads[0].as_bytes())
        .await
        .unwrap();
    publisher
        .publish(a_topic_id(), payloads[1].as_bytes())
        .await
        .unwrap();
    let first = fallback
        .decode(within_timeout(subscriber.receive()).await.unwrap().payload)
        .unwrap();
    let second = fallback
        .decode(within_timeout(subscriber.receive()).await.unwrap().payload)
        .unwrap();
    subscriber.close().await.unwrap();
    publisher.close().await.unwrap();
    server.shutdown().await;

    assert_eq!([first, second], values);
}

#[tokio::test]
async fn publications_arrive_with_the_topic_reliability_and_opaque_payload_intact() {
    let server = a_test_server().build();
    let mut client = server.connect().await;
    client.subscribe(a_topic_id()).await.unwrap();

    client
        .publish(a_topic_id(), an_opaque_payload())
        .await
        .unwrap();
    let delivery = within_timeout(client.receive()).await.unwrap();
    let received = (
        delivery.topic_id,
        delivery.reliability,
        delivery.payload.to_vec(),
    );
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(
        received,
        (
            a_topic_id(),
            Reliability::Reliable,
            an_opaque_payload().to_vec()
        )
    );
}

#[tokio::test]
async fn unknown_topics_reject_each_request_without_closing_the_connection() {
    let server = a_test_server().build();
    let mut client = server.connect().await;

    let subscription = client.subscribe(an_unregistered_topic_id()).await;
    let unsubscription = client.unsubscribe(an_unregistered_topic_id()).await;
    let publication = client
        .publish(an_unregistered_topic_id(), a_payload())
        .await;
    client.subscribe(a_topic_id()).await.unwrap();
    client.publish(a_topic_id(), a_payload()).await.unwrap();
    let received = within_timeout(client.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        subscription,
        Err(RequestError::SubscriptionRejected(
            SubscriptionRejection::TopicNotRegistered
        ))
    ));
    assert!(matches!(
        unsubscription,
        Err(RequestError::SubscriptionRejected(
            SubscriptionRejection::TopicNotRegistered
        ))
    ));
    assert!(matches!(
        publication,
        Err(RequestError::PublishRejected(
            PublishRejection::TopicNotRegistered
        ))
    ));
    assert_eq!(received, a_payload());
}

#[tokio::test]
async fn each_client_receives_only_its_subscribed_topic() {
    let server = a_test_server().build();
    let mut first = server.connect().await;
    let mut second = server.connect().await;
    first.subscribe(a_topic_id()).await.unwrap();
    second.subscribe(another_topic_id()).await.unwrap();

    first
        .publish(another_topic_id(), another_payload())
        .await
        .unwrap();
    second.publish(a_topic_id(), a_payload()).await.unwrap();
    let first_delivery = within_timeout(first.receive()).await.unwrap();
    let first_received = (first_delivery.topic_id, first_delivery.payload.to_vec());
    let second_delivery = within_timeout(second.receive()).await.unwrap();
    let second_received = (second_delivery.topic_id, second_delivery.payload.to_vec());
    first.close().await.unwrap();
    second.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(first_received, (a_topic_id(), a_payload().to_vec()));
    assert_eq!(
        second_received,
        (another_topic_id(), another_payload().to_vec())
    );
}

#[tokio::test]
async fn an_unsubscribed_topic_is_skipped_before_the_next_subscribed_delivery() {
    let server = a_test_server().build();
    let mut client = server.connect().await;
    client.subscribe(a_topic_id()).await.unwrap();
    client.subscribe(another_topic_id()).await.unwrap();

    client.unsubscribe(a_topic_id()).await.unwrap();
    client.publish(a_topic_id(), a_payload()).await.unwrap();
    client
        .publish(another_topic_id(), another_payload())
        .await
        .unwrap();
    let delivery = within_timeout(client.receive()).await.unwrap();
    let received = (delivery.topic_id, delivery.payload.to_vec());
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(received, (another_topic_id(), another_payload().to_vec()));
}

#[tokio::test]
async fn split_handles_can_publish_while_waiting_for_a_delivery() {
    let server = a_test_server().build();
    let mut client = server.connect().await;
    client.subscribe(a_topic_id()).await.unwrap();
    let (mut sender, mut receiver) = client.split();

    let (published, received) = within_timeout(async {
        tokio::join!(
            sender.publish(a_topic_id(), a_payload()),
            receiver.receive()
        )
    })
    .await;
    let delivery = received.unwrap();
    sender.close().await.unwrap();
    server.shutdown().await;

    assert!(published.is_ok());
    assert_eq!(delivery.topic_id, a_topic_id());
    assert_eq!(delivery.payload, a_payload());
}

#[tokio::test]
async fn a_local_encoding_failure_leaves_the_connection_usable() {
    let server = a_test_server().build();
    let mut config = server.client_config();
    config.message_limits = MessageLimits::new(NonZeroUsize::new(SMALL_FRAME_LIMIT_BYTES).unwrap());
    let mut client = within_timeout(RelayConnection::connect(config))
        .await
        .unwrap();
    let oversized_payload = vec![0; SMALL_FRAME_LIMIT_BYTES];
    let expected = oversized_publication_error(&oversized_payload, SMALL_FRAME_LIMIT_BYTES);

    let rejected = client.publish(a_topic_id(), &oversized_payload).await;
    client.subscribe(a_topic_id()).await.unwrap();
    client.publish(a_topic_id(), a_payload()).await.unwrap();
    let received = within_timeout(client.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        rejected,
        Err(RequestError::Encode(error)) if error == expected
    ));
    assert_eq!(received, a_payload());
}

#[tokio::test]
async fn dropping_the_sender_preserves_deliveries_to_the_remaining_receiver() {
    let server = a_test_server().build();
    let mut subscriber = server.connect().await;
    let mut publisher = server.connect().await;
    subscriber.subscribe(a_topic_id()).await.unwrap();
    let (sender, mut receiver) = subscriber.split();

    drop(sender);
    publisher.publish(a_topic_id(), a_payload()).await.unwrap();
    let received = within_timeout(receiver.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    drop(receiver);
    publisher.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(received, a_payload());
}
