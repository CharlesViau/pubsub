use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::topic::{a_topic_id, another_topic_id};
use crate::fixtures::topic_registry::{
    a_topic_registry, an_empty_topic_registry, dispatch_recipients,
};
use broker::domain::topic_registry::PublishError;
use broker::domain::topic_registry::error::SubscribeError;

#[test]
fn publish_returns_the_message_when_its_topic_is_not_registered() {
    let mut topic_registry = an_empty_topic_registry().build();

    let publication = topic_registry.publish(a_message().build());

    assert!(matches!(
        publication,
        Err(PublishError::TopicNotRegistered(message))
            if message.topic_id() == a_topic_id() && message.payload() == a_payload()
    ));
}

#[test]
fn published_message_is_included_in_its_topic_dispatch() {
    let mut topic_registry = a_topic_registry().without_messages().build();

    topic_registry
        .publish(a_message().build())
        .expect("the topic is registered");
    let received = topic_registry
        .take_next_dispatch(a_topic_id())
        .unwrap()
        .expect("a message was published");

    assert_eq!(received.message.payload(), a_payload());
}

#[test]
fn subscribe_rejects_an_unregistered_topic() {
    let mut topic_registry = an_empty_topic_registry().build();

    let result = topic_registry.subscribe(a_client_id(), a_topic_id());

    assert_eq!(
        result,
        Err(SubscribeError::TopicNotRegistered(a_topic_id()))
    );
}

#[test]
fn subscribe_creates_a_subscription_for_a_registered_topic() {
    let mut topic_registry = a_topic_registry().without_subscriptions().build();

    let result = topic_registry.subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(true));
}

#[test]
fn a_dispatch_includes_the_client_subscribed_to_the_topic() {
    let mut topic_registry = a_topic_registry().build();

    let subscribers = dispatch_recipients(&mut topic_registry, a_topic_id());

    assert_eq!(subscribers, vec![a_client_id()]);
}

#[test]
fn unsubscribing_removes_the_client_from_the_topic() {
    let mut topic_registry = a_topic_registry().build();

    topic_registry
        .unsubscribe(a_client_id(), a_topic_id())
        .unwrap();
    let remaining = dispatch_recipients(&mut topic_registry, a_topic_id());

    assert!(remaining.is_empty());
}

#[test]
fn unsubscribing_from_supplied_topics_removes_both_subscriptions() {
    let mut topic_registry = a_topic_registry()
        .with_subscription(a_client_id(), another_topic_id())
        .build();

    topic_registry.unsubscribe_from_topics(a_client_id(), [a_topic_id(), another_topic_id()]);
    let remaining = [a_topic_id(), another_topic_id()]
        .map(|topic_id| dispatch_recipients(&mut topic_registry, topic_id));

    assert_eq!(remaining, [Vec::new(), Vec::new()]);
}

#[test]
fn unsubscribing_from_supplied_topics_preserves_other_clients() {
    let mut topic_registry = a_topic_registry()
        .with_subscription(a_client_id(), another_topic_id())
        .with_subscription(another_client_id(), a_topic_id())
        .with_subscription(another_client_id(), another_topic_id())
        .build();

    topic_registry.unsubscribe_from_topics(a_client_id(), [a_topic_id(), another_topic_id()]);
    let remaining = [a_topic_id(), another_topic_id()]
        .map(|topic_id| dispatch_recipients(&mut topic_registry, topic_id));

    assert_eq!(
        remaining,
        [vec![another_client_id()], vec![another_client_id()]]
    );
}

#[test]
fn unsubscribing_from_supplied_topics_preserves_unlisted_subscriptions() {
    let mut topic_registry = a_topic_registry()
        .with_subscription(a_client_id(), another_topic_id())
        .build();

    topic_registry.unsubscribe_from_topics(a_client_id(), [a_topic_id()]);
    let remaining = [a_topic_id(), another_topic_id()]
        .map(|topic_id| dispatch_recipients(&mut topic_registry, topic_id));

    assert_eq!(remaining, [Vec::new(), vec![a_client_id()]]);
}

#[test]
fn cleanup_skips_missing_topics_and_absent_subscriptions() {
    let mut topic_registry = a_topic_registry().build();

    topic_registry.unsubscribe_from_topics(
        a_client_id(),
        [another_topic_id(), a_topic_id(), a_topic_id()],
    );
    let remaining = dispatch_recipients(&mut topic_registry, a_topic_id());

    assert!(remaining.is_empty());
}
