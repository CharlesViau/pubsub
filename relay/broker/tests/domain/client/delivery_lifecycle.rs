use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::{
    a_broker_with_pending_delivery, a_client_connection, a_client_with_pending_delivery,
    a_connected_client,
};
use broker::domain::client::{ClientConnection, ClientDisconnectReason};
use std::num::NonZeroUsize;

#[test]
fn completing_a_receipt_keeps_the_connection_open() {
    let connection = a_client_connection();
    let mut client = a_client_with_pending_delivery(connection.clone());
    let batch = client
        .next_delivery_batch(None, NonZeroUsize::MIN)
        .unwrap()
        .unwrap();
    let (_, receipt) = batch.into_parts();

    let next = client
        .next_delivery_batch(Some(receipt), NonZeroUsize::MIN)
        .unwrap();

    assert_eq!(
        (
            next.is_none(),
            connection.is_open(),
            connection.close_reasons()
        ),
        (true, true, vec![])
    );
}

#[test]
fn abandoning_a_receipt_closes_the_connection_even_when_its_messages_are_kept() {
    let connection = a_client_connection();
    let mut client = a_client_with_pending_delivery(connection.clone());
    let batch = client
        .next_delivery_batch(None, NonZeroUsize::MIN)
        .unwrap()
        .unwrap();
    let (messages, receipt) = batch.into_parts();

    drop(receipt);

    assert_eq!(
        (
            messages.len(),
            connection.is_open(),
            connection.close_reasons()
        ),
        (
            1,
            false,
            vec![ClientDisconnectReason::ResynchronizationRequired]
        ),
    );
}

#[test]
fn an_abandoned_old_receipt_preserves_the_close_reason_and_new_connection() {
    let previous = a_client_connection();
    let replacement = a_client_connection();
    let mut broker = a_broker_with_pending_delivery(previous.clone());
    let batch = broker
        .next_delivery_batch(a_client_id(), None, NonZeroUsize::MIN)
        .unwrap()
        .unwrap();
    let (_, receipt) = batch.into_parts();
    broker.disconnect(a_client_id());
    let registered = broker.register_client(a_connected_client(replacement.clone()));

    drop(receipt);

    assert_eq!(
        (
            registered,
            previous.close_reasons(),
            replacement.is_open(),
            replacement.close_reasons()
        ),
        (
            true,
            vec![ClientDisconnectReason::Disconnected],
            true,
            vec![]
        ),
    );
}
