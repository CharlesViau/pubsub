use crate::fixtures::broker::{
    a_broker, a_broker_with_a_full_mailbox, a_broker_with_an_unreliable_overflow,
    a_broker_with_two_subscribers, take_delivery_payloads,
};
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{
    a_topic_id, capacity_for_no_messages, capacity_for_one_message, capacity_for_two_messages,
};
use broker::domain::client_registry::ClientNotConnected;
use broker::domain::message::Reliability;
use broker::domain::topic_registry::error::TopicLookupError;
use std::sync::Arc;

#[test]
fn dispatch_returns_none_when_the_topic_is_empty() -> Result<(), TopicLookupError> {
    let mut broker = a_broker().without_pending_messages().build();

    let result = broker.dispatch_next_topic_message(a_topic_id())?;

    assert!(result.is_none());
    Ok(())
}

#[test]
fn dispatch_returns_an_empty_recipient_report_with_the_original_message()
-> Result<(), TopicLookupError> {
    let mut broker = a_broker().without_subscriptions().build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    assert_eq!(report.message.topic_id, a_topic_id());
    assert_eq!(report.message.payload.as_slice(), another_payload());
    Ok(())
}

#[test]
fn dispatch_consumes_a_message_with_no_subscribers() -> Result<(), TopicLookupError> {
    let mut broker = a_broker().without_subscriptions().build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let next = broker.dispatch_next_topic_message(a_topic_id())?;

    assert!(next.is_none());
    Ok(())
}

#[test]
fn dispatch_queues_the_published_message_for_a_connected_subscriber()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_dispatched_messages().build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("the subscriber receives the message");

    assert_eq!(received.payload.as_slice(), another_payload());
    Ok(())
}

#[test]
fn dispatch_preserves_publication_reliability() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_messages().build();
    let message = a_message()
        .with_reliability(Reliability::Unreliable)
        .build();

    broker.publish(message)?;
    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("the subscriber receives the message");

    assert_eq!(received.reliability, Reliability::Unreliable);
    Ok(())
}

#[test]
fn dispatch_leaves_a_connected_client_without_a_subscription_with_an_empty_mailbox()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_subscriptions().build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker.take_next_message_for_client(a_client_id())?;

    assert!(received.is_none());
    Ok(())
}

#[test]
fn dispatch_reports_an_unregistered_topic() {
    let mut broker = a_broker().without_topics().build();

    let result = broker.dispatch_next_topic_message(a_topic_id());

    assert!(matches!(result, Err(TopicLookupError::TopicNotRegistered(id)) if id == a_topic_id()));
}

#[test]
fn dispatch_reports_both_connected_subscribers_as_queued() -> Result<(), TopicLookupError> {
    let mut broker = a_broker_with_two_subscribers().build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert_eq!(
        report.queued_client_ids.len(),
        [a_client_id(), another_client_id()].len()
    );
    assert!(report.queued_client_ids.contains(&a_client_id()));
    assert!(report.queued_client_ids.contains(&another_client_id()));
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn dispatch_delivers_one_shared_message_to_both_subscribers()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker_with_two_subscribers()
        .without_dispatched_messages()
        .build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");
    let first = broker
        .take_next_message_for_client(a_client_id())?
        .expect("the first subscriber receives the message");
    let second = broker
        .take_next_message_for_client(another_client_id())?
        .expect("the second subscriber receives the message");
    let next = [
        broker.take_next_message_for_client(a_client_id())?,
        broker.take_next_message_for_client(another_client_id())?,
    ];
    let payloads = [first.payload.as_slice(), second.payload.as_slice()];

    assert_eq!(payloads, [another_payload(), another_payload()]);
    assert!(Arc::ptr_eq(&first, &report.message) && Arc::ptr_eq(&second, &report.message));
    assert!(next.iter().all(Option::is_none));
    Ok(())
}

#[test]
fn subscribing_twice_only_adds_the_subscription_once() -> Result<(), TopicLookupError> {
    let mut broker = a_broker().without_subscriptions().build();

    let added = [
        broker.subscribe(a_client_id(), a_topic_id())?,
        broker.subscribe(a_client_id(), a_topic_id())?,
    ];

    assert_eq!(added, [true, false]);
    Ok(())
}

#[test]
fn unsubscribing_twice_only_removes_the_subscription_once() -> Result<(), TopicLookupError> {
    let mut broker = a_broker().build();

    let removed = [
        broker.unsubscribe(a_client_id(), a_topic_id())?,
        broker.unsubscribe(a_client_id(), a_topic_id())?,
    ];

    assert_eq!(removed, [true, false]);
    Ok(())
}

#[test]
fn dispatch_uses_subscriptions_after_changes_made_since_publication()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .with_connected_client(another_client_id())
        .without_dispatched_messages()
        .build();

    broker.unsubscribe(a_client_id(), a_topic_id())?;
    broker.subscribe(another_client_id(), a_topic_id())?;
    broker.dispatch_next_topic_message(a_topic_id())?;
    let departed = broker.take_next_message_for_client(a_client_id())?;
    let received = broker
        .take_next_message_for_client(another_client_id())?
        .expect("the current subscriber receives the message");

    assert!(departed.is_none());
    assert_eq!(received.payload.as_slice(), another_payload());
    Ok(())
}

#[test]
fn dispatch_reports_connected_and_disconnected_subscribers_separately()
-> Result<(), TopicLookupError> {
    let mut broker = a_broker()
        .without_clients()
        .with_connected_client(another_client_id())
        .with_subscription(another_client_id(), a_topic_id())
        .build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert_eq!(report.queued_client_ids, [another_client_id()]);
    assert!(report.full_client_ids.is_empty());
    assert_eq!(report.disconnected_client_ids, [a_client_id()]);
    Ok(())
}

#[test]
fn a_disconnected_subscriber_does_not_prevent_delivery_to_a_connected_subscriber()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .without_clients()
        .with_connected_client(another_client_id())
        .with_subscription(another_client_id(), a_topic_id())
        .without_dispatched_messages()
        .build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker
        .take_next_message_for_client(another_client_id())?
        .expect("the connected subscriber receives the message");
    let disconnected = broker.take_next_message_for_client(a_client_id());

    assert_eq!(received.payload.as_slice(), another_payload());
    assert!(matches!(disconnected, Err(ClientNotConnected(id)) if id == a_client_id()));
    Ok(())
}

#[test]
fn dispatch_reports_a_full_mailbox_and_preserves_the_rejected_message()
-> Result<(), TopicLookupError> {
    let mut broker = a_broker_with_a_full_mailbox().build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a second message was pending");

    assert_eq!(report.queued_client_ids, [another_client_id()]);
    assert_eq!(report.full_client_ids, [a_client_id()]);
    assert!(report.disconnected_client_ids.is_empty());
    assert_eq!(report.message.topic_id, a_topic_id());
    assert_eq!(report.message.payload.as_slice(), another_payload());
    Ok(())
}

#[test]
fn unreliable_overflow_keeps_the_original_message_without_adding_the_rejected_message()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker_with_an_unreliable_overflow().build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let received =
        take_delivery_payloads(&mut broker, a_client_id(), capacity_for_one_message() + 1)?;

    assert_eq!(received, [Some(a_payload().to_vec()), None]);
    Ok(())
}

#[test]
fn a_full_mailbox_does_not_prevent_another_subscriber_receiving_both_messages_in_order()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker_with_a_full_mailbox().build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = take_delivery_payloads(
        &mut broker,
        another_client_id(),
        capacity_for_two_messages() + 1,
    )?;

    assert_eq!(
        received,
        [
            Some(a_payload().to_vec()),
            Some(another_payload().to_vec()),
            None
        ]
    );
    Ok(())
}

#[test]
fn dispatch_consumes_the_topic_message_even_when_a_mailbox_rejects_it()
-> Result<(), TopicLookupError> {
    let mut broker = a_broker_with_a_full_mailbox().build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let next = broker.dispatch_next_topic_message(a_topic_id())?;

    assert!(next.is_none());
    Ok(())
}

#[test]
fn dispatch_reports_a_full_mailbox_even_when_no_recipient_accepts_the_message()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .without_dispatched_messages()
        .with_client_capacity(a_client_id(), capacity_for_no_messages())
        .build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");
    let received = broker.take_next_message_for_client(a_client_id());

    assert!(report.queued_client_ids.is_empty());
    assert_eq!(report.full_client_ids, [a_client_id()]);
    assert!(report.disconnected_client_ids.is_empty());
    assert_eq!(report.message.payload.as_slice(), another_payload());
    assert!(matches!(received, Err(ClientNotConnected(id)) if id == a_client_id()));
    Ok(())
}

#[test]
fn a_dispatch_rejected_by_every_mailbox_frees_topic_capacity() -> Result<(), TopicLookupError> {
    let mut broker = a_broker()
        .without_dispatched_messages()
        .with_topic_capacity(a_topic_id(), capacity_for_one_message())
        .with_client_capacity(a_client_id(), capacity_for_no_messages())
        .build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    let next = broker.dispatch_next_topic_message(a_topic_id())?;
    let published = broker.publish(a_message().build());

    assert!(next.is_none());
    assert!(published.is_ok());
    Ok(())
}

#[test]
fn reading_a_mailbox_changes_the_next_dispatch_from_full_to_queued()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .build();

    broker
        .take_next_message_for_client(a_client_id())?
        .expect("the first publication was queued");
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a second message was pending");

    assert_eq!(report.queued_client_ids, [a_client_id()]);
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn reading_a_mailbox_allows_the_next_shared_message_to_be_queued_once()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .build();

    broker
        .take_next_message_for_client(a_client_id())?
        .expect("the first publication was queued");
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a second message was pending");
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("reading freed capacity");
    let next = broker.take_next_message_for_client(a_client_id())?;

    assert_eq!(received.payload.as_slice(), another_payload());
    assert!(Arc::ptr_eq(&received, &report.message));
    assert!(next.is_none());
    Ok(())
}
