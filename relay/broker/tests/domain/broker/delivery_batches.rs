use crate::fixtures::broker::{a_broker, a_broker_with_two_subscribers};
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::topic::{a_topic_id, capacity_for_two_messages};
use broker::domain::client::DeliveryBatchError;
use broker::domain::client_registry::ClientNotConnected;
use broker::domain::message::Reliability;
use std::num::NonZeroUsize;

const BATCH_SIZE: NonZeroUsize = NonZeroUsize::new(2).unwrap();

#[test]
fn batch_reservations_are_independent_for_each_client() {
    let mut broker = a_broker_with_two_subscribers().build();
    let _first = broker
        .next_delivery_batch(a_client_id(), None, BATCH_SIZE)
        .unwrap()
        .expect("the first client has a message to reserve");

    let second = broker
        .next_delivery_batch(another_client_id(), None, BATCH_SIZE)
        .unwrap();

    assert!(second.is_some());
}

#[test]
fn a_disconnected_client_cannot_start_a_delivery_batch() {
    let mut broker = a_broker().without_clients().without_messages().build();

    let result = broker.next_delivery_batch(a_client_id(), None, BATCH_SIZE);

    assert!(
        matches!(result, Err(DeliveryBatchError::ClientNotConnected(id)) if id == a_client_id())
    );
}

#[test]
fn a_receipt_from_before_reconnection_cannot_complete_the_new_batch() {
    let mut broker = a_broker().build();
    let batch = broker
        .next_delivery_batch(a_client_id(), None, BATCH_SIZE)
        .unwrap()
        .unwrap();
    let (_, old_receipt) = batch.into_parts();
    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    broker.subscribe(a_client_id(), a_topic_id()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let _current = broker
        .next_delivery_batch(a_client_id(), None, BATCH_SIZE)
        .unwrap()
        .expect("the reconnected client has a new batch");

    let result = broker.next_delivery_batch(a_client_id(), Some(old_receipt), BATCH_SIZE);

    assert!(matches!(result, Err(DeliveryBatchError::InvalidReceipt(_))));
}

#[test]
fn reliable_overflow_counts_reserved_batch_messages() {
    let mut broker = a_broker().build();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let _batch = broker
        .next_delivery_batch(a_client_id(), None, BATCH_SIZE)
        .unwrap()
        .expect("the queued messages are reserved for delivery");
    broker.publish(a_message().build()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();

    broker.publish(a_message().build()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let result = broker.take_next_message_for_client(a_client_id());

    assert!(matches!(result, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[test]
fn unreliable_overflow_keeps_the_batch_and_subscription() {
    let mut broker = a_broker().build();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let batch = broker
        .next_delivery_batch(a_client_id(), None, BATCH_SIZE)
        .unwrap()
        .unwrap();
    let (_, receipt) = batch.into_parts();
    broker.publish(a_message().build()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    broker
        .publish(
            a_message()
                .with_reliability(Reliability::Unreliable)
                .build(),
        )
        .unwrap();

    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();
    let next = broker
        .next_delivery_batch(a_client_id(), Some(receipt), BATCH_SIZE)
        .unwrap();
    let still_subscribed = !broker.subscribe(a_client_id(), a_topic_id()).unwrap();

    assert_eq!(report.full_client_ids, [a_client_id()]);
    assert!(next.is_some());
    assert!(still_subscribed);
}
