use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::a_topic;

#[test]
fn dequeue_preserves_insertion_order() {
    let mut topic = a_topic();
    let first_message = a_message().with_payload(a_payload()).build();
    let second_message = a_message().with_payload(another_payload()).build();

    topic.enqueue(first_message);
    topic.enqueue(second_message);

    assert_eq!(topic.dequeue().unwrap().payload, a_payload());
    assert_eq!(topic.dequeue().unwrap().payload, another_payload());
    assert!(topic.dequeue().is_none());
}

#[test]
fn adding_the_same_subscriber_twice_only_succeeds_the_first_time() {
    let mut topic = a_topic();
    let client_id = a_client_id();

    assert!(topic.add_subscriber(client_id));
    assert!(!topic.add_subscriber(client_id));
}

#[test]
fn subscriber_ids_returns_each_subscribed_client_once() {
    let mut topic = a_topic();
    let expected = [a_client_id(), another_client_id()];

    for client_id in expected {
        topic.add_subscriber(client_id);
    }

    let received: Vec<_> = topic.subscriber_ids().collect();

    assert_eq!(received.len(), expected.len());
    for client_id in expected {
        assert!(
            received.contains(&client_id),
            "missing subscriber: {client_id:?}"
        );
    }
}

#[test]
fn removing_a_subscriber_keeps_the_other_subscriber() {
    let mut topic = a_topic();
    let leaving = a_client_id();
    let staying = another_client_id();
    topic.add_subscriber(leaving);
    topic.add_subscriber(staying);

    topic.remove_subscriber(leaving);

    assert!(topic.subscriber_ids().eq([staying]));
}
