use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{
    a_topic, a_topic_id, capacity_for_no_messages, capacity_for_one_message,
};

#[test]
fn dequeue_preserves_insertion_order_and_consumes_each_message() {
    let mut topic = a_topic()
        .with_messages([
            a_message().build(),
            a_message().with_payload(another_payload()).build(),
        ])
        .build();

    let received = [topic.dequeue(), topic.dequeue(), topic.dequeue()]
        .map(|message| message.map(|message| message.payload().to_vec()));

    assert_eq!(
        received,
        [
            Some(a_payload().to_vec()),
            Some(another_payload().to_vec()),
            None
        ]
    );
}

#[test]
fn zero_capacity_rejects_the_original_message() {
    let mut topic = a_topic()
        .without_messages()
        .with_capacity(capacity_for_no_messages())
        .build();

    let result = topic.enqueue(a_message().build());

    assert!(matches!(
        result,
        Err(message) if message.topic_id() == a_topic_id() && message.payload() == a_payload()
    ));
}

#[test]
fn zero_capacity_keeps_the_queue_empty() {
    let mut topic = a_topic()
        .without_messages()
        .with_capacity(capacity_for_no_messages())
        .build();

    let _rejected = topic.enqueue(a_message().build());
    let received = topic.dequeue();

    assert!(received.is_none());
}

#[test]
fn dequeue_frees_capacity_for_the_original_rejected_message() {
    let mut topic = a_topic().with_capacity(capacity_for_one_message()).build();
    let rejected = topic
        .enqueue(a_message().with_payload(another_payload()).build())
        .expect_err("the fixture queue is full");

    let first = topic.dequeue();
    topic.enqueue(rejected).expect("dequeue freed capacity");
    let received = [first, topic.dequeue(), topic.dequeue()]
        .map(|message| message.map(|message| message.payload().to_vec()));

    assert_eq!(
        received,
        [
            Some(a_payload().to_vec()),
            Some(another_payload().to_vec()),
            None
        ]
    );
}

#[test]
fn adding_the_same_subscriber_twice_only_succeeds_the_first_time() {
    let mut topic = a_topic().without_subscribers().build();

    let added = [
        topic.add_subscriber(a_client_id()),
        topic.add_subscriber(a_client_id()),
    ];

    assert_eq!(added, [true, false]);
}

#[test]
fn subscriber_ids_returns_each_subscribed_client_once() {
    let topic = a_topic()
        .with_subscribers([a_client_id(), another_client_id()])
        .build();
    let mut expected = [a_client_id(), another_client_id()];
    expected.sort_unstable_by_key(|id| id.0);

    let mut received: Vec<_> = topic.subscriber_ids().collect();
    received.sort_unstable_by_key(|id| id.0);

    assert_eq!(received, expected);
}

#[test]
fn removing_a_subscriber_keeps_the_other_subscriber() {
    let mut topic = a_topic()
        .with_subscribers([a_client_id(), another_client_id()])
        .build();

    topic.remove_subscriber(a_client_id());
    let remaining: Vec<_> = topic.subscriber_ids().collect();

    assert_eq!(remaining, vec![another_client_id()]);
}
