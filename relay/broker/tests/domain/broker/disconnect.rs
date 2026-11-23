use crate::fixtures::broker::{
    a_broker, a_broker_with_two_subscribers, a_broker_with_two_subscribers_on_two_topics,
};
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{a_topic_id, another_topic_id, capacity_for_two_messages};
use broker::domain::client_registry::ClientNotConnected;

#[test]
fn disconnect_removes_the_client() {
    let mut broker = a_broker().build();

    broker.disconnect(a_client_id());
    let result = broker.take_next_message_for_client(a_client_id());

    assert!(matches!(result, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[test]
fn disconnect_removes_subscriptions_from_every_topic() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .without_messages()
        .with_subscription(a_client_id(), another_topic_id())
        .build();

    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let mut reports = Vec::new();
    let mut deliveries = Vec::new();
    for topic_id in [a_topic_id(), another_topic_id()] {
        broker.publish(a_message().with_topic_id(topic_id).build())?;
        reports.push(broker.dispatch_next_topic_message(topic_id)?);
        deliveries.push(broker.take_next_message_for_client(a_client_id())?);
    }

    assert!(reports.iter().all(Option::is_some));
    assert!(deliveries.iter().all(Option::is_none));
    Ok(())
}

#[test]
fn disconnect_before_the_first_connection_removes_the_subscription()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_clients().build();

    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn disconnect_preserves_another_clients_pending_message() -> Result<(), Box<dyn std::error::Error>>
{
    let mut broker = a_broker_with_two_subscribers().build();

    broker.disconnect(a_client_id());
    let received = broker
        .take_next_message_for_client(another_client_id())?
        .expect("the other client keeps its pending message");

    assert_eq!(received.payload.as_slice(), a_payload());
    Ok(())
}

#[test]
fn disconnect_preserves_another_clients_subscriptions() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker_with_two_subscribers_on_two_topics()
        .without_messages()
        .build();

    broker.disconnect(a_client_id());
    let mut received_payloads = Vec::new();
    for topic_id in [a_topic_id(), another_topic_id()] {
        broker.publish(a_message().with_topic_id(topic_id).build())?;
        broker.dispatch_next_topic_message(topic_id)?;
        let received = broker
            .take_next_message_for_client(another_client_id())?
            .expect("the other client keeps each subscription");
        received_payloads.push(received.payload.clone());
    }
    let next = broker.take_next_message_for_client(another_client_id())?;

    assert_eq!(received_payloads, [a_payload(), a_payload()]);
    assert!(next.is_none());
    Ok(())
}

#[test]
fn disconnect_after_partial_unsubscription_preserves_other_clients()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker_with_two_subscribers_on_two_topics()
        .without_messages()
        .build();

    broker.unsubscribe(a_client_id(), a_topic_id())?;
    broker.disconnect(a_client_id());
    let mut reports = Vec::new();
    for topic_id in [a_topic_id(), another_topic_id()] {
        broker.publish(a_message().with_topic_id(topic_id).build())?;
        reports.push(
            broker
                .dispatch_next_topic_message(topic_id)?
                .expect("each topic has a publication"),
        );
    }

    for report in reports {
        assert_eq!(report.queued_client_ids, [another_client_id()]);
        assert!(report.full_client_ids.is_empty());
        assert!(report.disconnected_client_ids.is_empty());
    }
    Ok(())
}

#[test]
fn resubscribing_after_the_last_unsubscription_allows_repeated_disconnect()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_dispatched_messages().build();

    let removed = broker.unsubscribe(a_client_id(), a_topic_id())?;
    let restored = broker.subscribe(a_client_id(), a_topic_id())?;
    broker.disconnect(a_client_id());
    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert!(removed);
    assert!(restored);
    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn duplicate_subscription_does_not_prevent_disconnect_cleanup()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker_with_two_subscribers()
        .without_dispatched_messages()
        .build();

    let duplicate = broker.subscribe(a_client_id(), a_topic_id())?;
    broker.disconnect(a_client_id());
    let report = broker
        .dispatch_next_topic_message(a_topic_id())?
        .expect("a message was pending");

    assert!(!duplicate);
    assert_eq!(report.queued_client_ids, [another_client_id()]);
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
    Ok(())
}

#[test]
fn reconnecting_starts_with_an_empty_mailbox() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().build();

    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let next = broker.take_next_message_for_client(a_client_id())?;

    assert!(next.is_none());
    Ok(())
}

#[test]
fn a_reconnected_client_can_subscribe_again() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker().without_pending_messages().build();

    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let subscribed = broker.subscribe(a_client_id(), a_topic_id())?;
    broker.publish(a_message().with_payload(another_payload()).build())?;
    broker.dispatch_next_topic_message(a_topic_id())?;
    let received = broker
        .take_next_message_for_client(a_client_id())?
        .expect("a fresh subscription receives the new publication");
    let next = broker.take_next_message_for_client(a_client_id())?;

    assert!(subscribed);
    assert_eq!(received.payload.as_slice(), another_payload());
    assert!(next.is_none());
    Ok(())
}
