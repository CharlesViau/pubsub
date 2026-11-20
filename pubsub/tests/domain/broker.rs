use crate::fixtures::broker::{a_broker, an_empty_broker};
use crate::fixtures::client::a_client_id;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::topic::{a_topic_id, another_topic_id};
use pubsub::domain::broker::PublishError;
use pubsub::domain::broker::error::{SubscribeError, TopicLookupError};

#[test]
fn publish_returns_the_message_when_its_topic_is_not_registered() {
    let mut broker = an_empty_broker();
    let message = a_message().with_payload(a_payload()).build();
    let expected_topic_id = message.topic_id;

    let result = broker.publish(message);

    let Err(PublishError::TopicNotRegistered(rejected_message)) = result else {
        panic!("expected publish to return TopicNotRegistered");
    };

    assert_eq!(rejected_message.topic_id, expected_topic_id);
    assert_eq!(rejected_message.payload, a_payload());
}

#[test]
fn published_message_can_be_read_from_its_topic() {
    let mut broker = an_empty_broker();
    let message = a_message().with_payload(a_payload()).build();
    let topic_id = message.topic_id;
    broker.register_topic(topic_id);

    broker.publish(message).expect("topic is registered");

    let received = broker
        .take_next_message(topic_id)
        .expect("topic is registered")
        .expect("a message was published");

    assert_eq!(received.payload, a_payload());
}

#[test]
fn subscribe_rejects_an_unregistered_topic() {
    let mut broker = an_empty_broker();
    let topic_id = a_topic_id();

    let result = broker.subscribe(a_client_id(), topic_id);

    assert_eq!(result, Err(SubscribeError::TopicNotRegistered(topic_id)));
}

#[test]
fn subscribe_creates_a_subscription_for_a_registered_topic() {
    let mut broker = an_empty_broker();
    let topic_id = a_topic_id();
    broker.register_topic(topic_id);

    let result = broker.subscribe(a_client_id(), topic_id);

    assert_eq!(result, Ok(true));
}

#[test]
fn subscriber_ids_for_returns_the_client_subscribed_to_the_topic() {
    let mut broker = an_empty_broker();
    let topic_id = a_topic_id();
    let client_id = a_client_id();

    broker.register_topic(topic_id);
    broker
        .subscribe(client_id, topic_id)
        .expect("topic is registered");

    let subscribers = broker
        .subscriber_ids_for(topic_id)
        .expect("topic is registered");

    assert!(subscribers.eq([client_id]));
}

#[test]
fn unsubscribing_removes_the_client_from_the_topic() -> Result<(), TopicLookupError> {
    let client_id = a_client_id();
    let topic_id = a_topic_id();
    let mut broker = a_broker().with_subscription(client_id, topic_id).build();

    broker.unsubscribe(client_id, topic_id)?;

    assert!(
        !broker
            .subscriber_ids_for(topic_id)?
            .any(|id| id == client_id)
    );
    Ok(())
}
#[test]
fn unsubscribing_from_all_topics_removes_both_subscriptions() -> Result<(), TopicLookupError> {
    let client_id = a_client_id();
    let first = a_topic_id();
    let second = another_topic_id();
    let mut broker = a_broker()
        .with_subscription(client_id, first)
        .with_subscription(client_id, second)
        .build();

    broker.unsubscribe_from_all_topics(client_id);

    for topic_id in [first, second] {
        assert!(
            broker
                .subscriber_ids_for(topic_id)?
                .all(|id| id != client_id)
        );
    }
    Ok(())
}
