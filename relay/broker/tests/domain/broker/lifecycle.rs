use crate::fixtures::broker::{a_broker, take_delivery_payloads};
use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{a_topic_id, capacity_for_one_message, capacity_for_two_messages};
use broker::domain::topic_registry::error::PublishError;

#[test]
fn connecting_an_already_connected_client_keeps_its_pending_message()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().build();

    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("connecting again preserves the existing mailbox");

    assert_eq!(received.payload.as_slice(), a_payload());
    Ok(())
}

#[test]
fn registering_an_existing_topic_keeps_its_subscriptions_and_pending_message()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_dispatched_messages().build();

    broker.register_topic(a_topic_id(), capacity_for_two_messages());
    let dispatched = broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("registering again preserves the publication and subscription");

    assert!(dispatched.is_some());
    assert_eq!(received.payload.as_slice(), another_payload());
    Ok(())
}

#[test]
fn a_client_can_subscribe_before_connecting() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_clients().build();

    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("the existing subscription takes effect when the client connects");

    assert_eq!(received.payload.as_slice(), another_payload());
    Ok(())
}

#[test]
fn connecting_after_subscribing_uses_the_requested_mailbox_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .without_clients()
        .without_dispatched_messages()
        .with_pending_messages([a_message().build(), a_message().build()])
        .build();

    broker.connect(
        a_client_id(),
        capacity_for_one_message(),
        an_open_connection(),
    );
    let first = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("the first message was pending");
    let second = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("the second message was pending");

    assert_eq!(first.queued_client_ids, [a_client_id()]);
    assert_eq!(second.full_client_ids, [a_client_id()]);
    assert!(second.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn unsubscribing_before_connecting_leaves_no_subscription() -> Result<(), Box<dyn std::error::Error>>
{
    let mut broker = a_broker().without_clients().build();

    let removed = broker.unsubscribe(a_client_id(), a_topic_id())?;
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert!(removed);
    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn dispatch_consumes_one_pending_message_per_call() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .with_pending_messages([a_message().build(), a_message().build()])
        .build();

    let reports = [
        broker.dispatch_next_topic_message(a_topic_id())?,
        broker.dispatch_next_topic_message(a_topic_id())?,
        broker.dispatch_next_topic_message(a_topic_id())?,
    ];
    let dispatched = reports.map(|report| report.is_some());

    assert_eq!(dispatched, [true, true, false]);
    Ok(())
}

#[test]
fn dispatch_preserves_publication_order_through_the_clients_mailbox()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .without_dispatched_messages()
        .with_pending_messages([
            a_message().build(),
            a_message().with_payload(another_payload()).build(),
        ])
        .build();

    broker.dispatch_next_topic_message(a_topic_id())?;
    broker.dispatch_next_topic_message(a_topic_id())?;
    let received =
        take_delivery_payloads(&mut broker, a_client_id(), capacity_for_two_messages() + 1)?;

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
fn publishing_to_an_unknown_topic_returns_the_original_message() {
    let mut broker = a_broker().without_topics().build();

    let result = broker.publish(a_message().build());

    assert!(matches!(
        result,
        Err(PublishError::TopicNotRegistered(message))
            if message.topic_id == a_topic_id() && message.payload == a_payload()
    ));
}

#[test]
fn connecting_an_existing_client_preserves_its_original_mailbox_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .build();

    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a second message was pending");

    assert_eq!(report.full_client_ids, [a_client_id()]);
    assert!(report.queued_client_ids.is_empty());
    Ok(())
}

#[test]
fn reconnecting_uses_the_new_mailbox_capacity() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .with_pending_messages([a_message().build(), a_message().build()])
        .build();

    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    broker.subscribe(a_client_id(), a_topic_id())?;
    let mut reports = Vec::new();
    for _ in 0..capacity_for_two_messages() {
        reports.push(
            broker
                .dispatch_next_topic_message(a_topic_id())?
                .expect("a message was pending"),
        );
    }

    for report in reports {
        assert_eq!(report.queued_client_ids, [a_client_id()]);
        assert!(report.full_client_ids.is_empty());
    }
    Ok(())
}
