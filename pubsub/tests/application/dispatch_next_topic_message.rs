use crate::fixtures::broker::{a_broker, an_empty_broker};
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::relay::{a_relay, an_empty_relay};
use crate::fixtures::topic::a_topic_id;
use pubsub::application::dispatch_next_topic_message;
use pubsub::domain::broker::error::TopicLookupError;

#[test]
fn dispatch_returns_false_when_the_topic_is_empty() {
    let mut broker = an_empty_broker();
    let mut relay = an_empty_relay();
    let topic_id = a_topic_id();
    broker.register_topic(topic_id);

    let result = dispatch_next_topic_message(&mut broker, &mut relay, topic_id);

    assert_eq!(result, Ok(false));
}

#[test]
fn dispatch_returns_true_for_a_message_with_no_subscribers() {
    let mut broker = an_empty_broker();
    let mut relay = an_empty_relay();
    let message = a_message().build();
    let topic_id = message.topic_id;
    broker.register_topic(topic_id);
    broker.publish(message).expect("topic is registered");

    let result = dispatch_next_topic_message(&mut broker, &mut relay, topic_id);

    assert_eq!(result, Ok(true));
}

#[test]
fn dispatch_queues_the_published_message_for_a_connected_subscriber()
-> Result<(), Box<dyn std::error::Error>> {
    let subscriber = a_client_id();
    let message = a_message().with_payload(a_payload()).build();
    let topic_id = message.topic_id;

    let mut relay = a_relay().with_connected_client(subscriber).build();
    let mut broker = a_broker()
        .with_subscription(subscriber, topic_id)
        .with_pending_message(message)
        .build();

    dispatch_next_topic_message(&mut broker, &mut relay, topic_id)?;

    let received = relay
        .take_next_message_for_client(subscriber)?
        .expect("the subscriber should have a message");

    assert_eq!(received.payload.as_slice(), a_payload());
    Ok(())
}

#[test]
fn dispatch_leaves_a_connected_client_without_a_subscription_with_an_empty_mailbox()
-> Result<(), Box<dyn std::error::Error>> {
    let client_id = a_client_id();
    let message = a_message().build();
    let topic_id = message.topic_id;
    let mut relay = a_relay().with_connected_client(client_id).build();
    let mut broker = a_broker().with_pending_message(message).build();

    dispatch_next_topic_message(&mut broker, &mut relay, topic_id)?;

    assert!(relay.take_next_message_for_client(client_id)?.is_none());
    Ok(())
}

#[test]
fn dispatch_reports_an_unregistered_topic() {
    let topic_id = a_topic_id();
    let mut broker = an_empty_broker();
    let mut relay = an_empty_relay();

    let result = dispatch_next_topic_message(&mut broker, &mut relay, topic_id);

    assert_eq!(result, Err(TopicLookupError::TopicNotRegistered(topic_id)));
}

#[test]
fn dispatch_delivers_one_message_to_both_subscribers() -> Result<(), Box<dyn std::error::Error>> {
    let first = a_client_id();
    let second = another_client_id();
    let message = a_message().build();
    let topic_id = message.topic_id;

    let mut relay = a_relay()
        .with_connected_client(first)
        .with_connected_client(second)
        .build();
    let mut broker = a_broker()
        .with_subscription(first, topic_id)
        .with_subscription(second, topic_id)
        .with_pending_message(message)
        .build();

    dispatch_next_topic_message(&mut broker, &mut relay, topic_id)?;

    for subscriber in [first, second] {
        assert!(relay.take_next_message_for_client(subscriber)?.is_some());
    }
    Ok(())
}
