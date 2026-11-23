mod connection;
mod delivery;
mod delivery_lifecycle;
mod delivery_queue;

use crate::fixtures::client::a_client;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::topic::{a_topic_id, another_topic_id};
use std::collections::HashSet;

#[test]
fn client_returns_the_message_queued_for_delivery() {
    let mut client = a_client().without_messages().build();
    let message = a_message().build();

    client
        .queue_for_delivery(message.into())
        .expect("the mailbox has space");

    let next = client
        .take_next_message_for_delivery()
        .expect("a message was queued for delivery");

    assert_eq!(next.payload.as_slice(), a_payload());
}

#[test]
fn adding_a_new_subscription_reports_a_change() {
    let mut client = a_client().without_subscriptions().build();

    let added = client.add_subscription(a_topic_id());

    assert!(added);
}

#[test]
fn adding_a_subscription_preserves_existing_subscriptions() {
    let mut client = a_client().build();

    client.add_subscription(another_topic_id());
    let subscriptions: HashSet<_> = client.subscribed_topic_ids().collect();

    assert_eq!(
        subscriptions,
        HashSet::from([a_topic_id(), another_topic_id()])
    );
}

#[test]
fn adding_an_existing_subscription_does_not_duplicate_it() {
    let mut client = a_client().build();

    let added = client.add_subscription(a_topic_id());
    let subscriptions: Vec<_> = client.subscribed_topic_ids().collect();

    assert!(!added);
    assert_eq!(subscriptions, [a_topic_id()]);
}

#[test]
fn removing_a_subscription_reports_a_change() {
    let mut client = a_client().build();

    let removed = client.remove_subscription(a_topic_id());

    assert!(removed);
}

#[test]
fn removing_a_subscription_preserves_other_subscriptions() {
    let mut client = a_client().with_subscription(another_topic_id()).build();

    client.remove_subscription(a_topic_id());
    let subscriptions: Vec<_> = client.subscribed_topic_ids().collect();

    assert_eq!(subscriptions, [another_topic_id()]);
}

#[test]
fn removing_an_unknown_subscription_preserves_existing_subscriptions() {
    let mut client = a_client().build();

    let removed = client.remove_subscription(another_topic_id());
    let subscriptions: Vec<_> = client.subscribed_topic_ids().collect();

    assert!(!removed);
    assert_eq!(subscriptions, [a_topic_id()]);
}
