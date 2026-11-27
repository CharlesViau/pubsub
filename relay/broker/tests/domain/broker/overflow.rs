use crate::fixtures::broker::{
    a_broker, a_broker_with_a_full_mailbox, a_broker_with_an_unreliable_overflow,
};
use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::another_payload;
use crate::fixtures::topic::{
    a_topic_id, another_topic_id, capacity_for_one_message, capacity_for_two_messages,
};
use broker::Reliability;
use broker::domain::client_registry::ClientNotConnected;

#[test]
fn a_reliable_replacement_preserves_the_connection_and_subscription() {
    let mut broker = a_broker()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .with_dispatched_message(
            a_message()
                .with_reliability(Reliability::Unreliable)
                .build(),
        )
        .build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();
    let delivered = broker.take_next_message_for_client(a_client_id());
    let was_subscribed = !broker.subscribe(a_client_id(), a_topic_id()).unwrap();

    assert_eq!(
        (
            report.queued_client_ids,
            report.full_client_ids.is_empty(),
            matches!(delivered, Ok(Some(message)) if message.payload() == another_payload() && message.reliability() == Reliability::Reliable),
            was_subscribed,
        ),
        (vec![a_client_id()], true, true, true)
    );
}

#[test]
fn reliable_overflow_disconnects_the_lagging_client() {
    let mut broker = a_broker_with_a_full_mailbox().build();

    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let received = broker.take_next_message_for_client(a_client_id());

    assert!(matches!(received, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[test]
fn reliable_overflow_identifies_the_client_requiring_resynchronization() {
    let mut broker = a_broker_with_a_full_mailbox().build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        report.clients_requiring_resynchronization(),
        [a_client_id()]
    );
}

#[test]
fn reliable_overflow_removes_subscriptions_from_every_topic() {
    let mut broker = a_broker()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .with_subscription(a_client_id(), another_topic_id())
        .build();

    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let mut received = Vec::new();
    for topic_id in [a_topic_id(), another_topic_id()] {
        broker
            .publish(a_message().with_topic_id(topic_id).build())
            .unwrap();
        broker.dispatch_next_topic_message(topic_id).unwrap();
        received.push(broker.take_next_message_for_client(a_client_id()).unwrap());
    }

    assert!(received.iter().all(Option::is_none));
}

#[test]
fn unreliable_overflow_preserves_the_subscription_for_later_publications() {
    let mut broker = a_broker_with_an_unreliable_overflow().build();

    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    broker.take_next_message_for_client(a_client_id()).unwrap();
    broker
        .publish(a_message().with_payload(another_payload()).build())
        .unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let received = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert!(matches!(received, Some(message) if message.payload() == another_payload()));
}

#[test]
fn unreliable_overflow_reports_the_full_client_without_requiring_resynchronization() {
    let mut broker = a_broker_with_an_unreliable_overflow().build();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(report.full_client_ids, [a_client_id()]);
    assert!(report.clients_requiring_resynchronization().is_empty());
}
