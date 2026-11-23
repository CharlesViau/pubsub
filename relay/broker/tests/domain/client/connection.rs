use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::{
    a_client_connection, a_client_with_pending_delivery, a_client_with_reserved_delivery,
    a_connected_client,
};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::topic::capacity_for_one_message;
use broker::Reliability;
use broker::domain::client::{
    Client, ClientDisconnectReason, ClientRole, DeliveryBatchError, QueueDeliveryError,
};
use broker::domain::client_registry::ClientRegistry;
use std::num::NonZeroUsize;
use std::sync::Arc;

#[test]
fn an_admitted_message_requests_delivery_on_its_connection() {
    let connection = a_client_connection();
    let mut client = a_connected_client(connection.clone());
    let message = Arc::new(a_message().build());

    client.queue_for_delivery(message.clone()).unwrap();
    let delivered = client.take_next_message_for_delivery().unwrap();

    assert_eq!(
        (
            connection.delivery_requests(),
            Arc::ptr_eq(&delivered, &message)
        ),
        (1, true)
    );
}

#[test]
fn pending_messages_share_one_delivery_notification() {
    let connection = a_client_connection();
    let mut client = a_connected_client(connection.clone());
    let messages = [Arc::new(a_message().build()), Arc::new(a_message().build())];

    for message in &messages {
        client.queue_for_delivery(message.clone()).unwrap();
    }
    let first = client.take_next_message_for_delivery().unwrap();
    let second = client.take_next_message_for_delivery().unwrap();

    assert_eq!(
        (
            connection.delivery_requests(),
            Arc::ptr_eq(&first, &messages[0]),
            Arc::ptr_eq(&second, &messages[1])
        ),
        (1, true, true)
    );
}

#[test]
fn an_active_batch_collects_new_messages_without_another_delivery_notification() {
    let connection = a_client_connection();
    let (mut client, completed) = a_client_with_reserved_delivery(connection.clone());
    let message = Arc::new(a_message().build());

    client.queue_for_delivery(message.clone()).unwrap();
    let batch = client
        .next_delivery_batch(Some(completed), NonZeroUsize::MIN)
        .unwrap()
        .unwrap();
    let (messages, receipt) = batch.into_parts();
    let remaining = client
        .next_delivery_batch(Some(receipt), NonZeroUsize::MIN)
        .unwrap();

    assert_eq!(
        (
            connection.delivery_requests(),
            messages.len(),
            Arc::ptr_eq(&messages[0], &message),
            remaining.is_none()
        ),
        (1, 1, true, true)
    );
}

#[test]
fn completing_the_last_batch_rearms_the_delivery_notification() {
    let connection = a_client_connection();
    let (mut client, completed) = a_client_with_reserved_delivery(connection.clone());
    let message = Arc::new(a_message().build());

    let empty = client
        .next_delivery_batch(Some(completed), NonZeroUsize::MIN)
        .unwrap();
    client.queue_for_delivery(message.clone()).unwrap();
    let delivered = client.take_next_message_for_delivery().unwrap();

    assert_eq!(
        (
            empty.is_none(),
            connection.delivery_requests(),
            Arc::ptr_eq(&delivered, &message)
        ),
        (true, 2, true)
    );
}

#[test]
fn a_full_mailbox_does_not_request_delivery_for_the_rejected_message() {
    let connection = a_client_connection();
    let mut client = Client::new_with_connection(
        a_client_id(),
        ClientRole::Player,
        capacity_for_one_message(),
        connection.clone(),
    );
    client
        .queue_for_delivery(a_message().build().into())
        .unwrap();
    let rejected = Arc::new(a_message().build());

    let result = client.queue_for_delivery(rejected.clone());

    assert!(
        matches!(result, Err(QueueDeliveryError::MailboxFull(message))
        if Arc::ptr_eq(&message, &rejected)
            && connection.delivery_requests() == 1
            && connection.close_reasons().is_empty())
    );
}

#[test]
fn a_reliable_replacement_does_not_repeat_the_delivery_notification() {
    let connection = a_client_connection();
    let mut client = Client::new(
        a_client_id(),
        capacity_for_one_message(),
        connection.clone(),
    );
    client
        .queue_for_delivery(
            a_message()
                .with_reliability(Reliability::Unreliable)
                .build()
                .into(),
        )
        .unwrap();
    let reliable = Arc::new(a_message().build());

    let result = client.queue_for_delivery(reliable.clone());
    let delivered = client.take_next_message_for_delivery();

    assert_eq!(
        (
            result.is_ok(),
            delivered.is_some_and(|message| Arc::ptr_eq(&message, &reliable)),
            connection.delivery_requests(),
            connection.close_reasons().is_empty(),
        ),
        (true, true, 1, true)
    );
}

#[test]
fn disconnecting_a_registered_client_closes_it_and_stops_delivery_requests() {
    let connection = a_client_connection();
    let mut registry = ClientRegistry::default();
    assert!(registry.register(a_connected_client(connection.clone())));

    let mut removed = registry
        .disconnect_with_reason(
            a_client_id(),
            broker::domain::client::ClientDisconnectReason::Disconnected,
        )
        .unwrap();
    let rejected = removed.queue_for_delivery(a_message().build().into());
    drop(removed);

    assert_eq!(
        (
            matches!(rejected, Err(QueueDeliveryError::ClientNotConnected(_))),
            connection.delivery_requests(),
            connection.close_reasons()
        ),
        (true, 0, vec![ClientDisconnectReason::Disconnected])
    );
}

#[test]
fn dropping_a_client_closes_its_connection_even_when_a_handle_is_retained() {
    let connection = a_client_connection();
    let client = a_connected_client(connection.clone());

    drop(client);

    assert_eq!(
        connection.close_reasons(),
        [ClientDisconnectReason::Disconnected]
    );
}

#[test]
fn connection_status_reflects_the_peer_closing_its_connection() {
    let connection = a_client_connection();
    let client = a_connected_client(connection.clone());
    let was_connected = client.is_connected();

    connection.close_from_peer();

    assert_eq!((was_connected, client.is_connected()), (true, false));
}

#[test]
fn a_client_without_a_connection_is_not_connected() {
    let mut registry = ClientRegistry::default();
    assert!(registry.register(a_connected_client(a_client_connection())));

    let disconnected = registry
        .disconnect_with_reason(
            a_client_id(),
            broker::domain::client::ClientDisconnectReason::Disconnected,
        )
        .unwrap();

    assert!(!disconnected.is_connected());
}

#[test]
fn a_peer_closed_client_returns_the_rejected_message_without_requesting_delivery() {
    let connection = a_client_connection();
    let mut client = a_client_with_pending_delivery(connection.clone());
    let rejected = Arc::new(a_message().build());
    connection.close_from_peer();

    let queued = client.queue_for_delivery(rejected.clone());

    assert!(
        matches!(queued, Err(QueueDeliveryError::ClientNotConnected(message))
            if Arc::ptr_eq(&message, &rejected) && connection.delivery_requests() == 1)
    );
}

#[test]
fn a_peer_closed_client_does_not_return_a_pending_message() {
    let connection = a_client_connection();
    let mut client = a_client_with_pending_delivery(connection.clone());
    connection.close_from_peer();

    let next = client.take_next_message_for_delivery();

    assert!(next.is_none());
}

#[test]
fn a_peer_closed_client_does_not_reserve_a_delivery_batch() {
    let connection = a_client_connection();
    let mut client = a_client_with_pending_delivery(connection.clone());
    let limit = NonZeroUsize::new(capacity_for_one_message()).unwrap();
    connection.close_from_peer();

    let batch = client.next_delivery_batch(None, limit);

    assert!(
        matches!(batch, Err(DeliveryBatchError::ClientNotConnected(id)) if id == a_client_id())
    );
}
