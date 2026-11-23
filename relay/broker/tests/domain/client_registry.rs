use crate::fixtures::client_connection::an_open_connection;
use std::sync::Arc;

use crate::fixtures::client::a_client_id;
use crate::fixtures::client_registry::a_client_registry;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{capacity_for_one_message, capacity_for_two_messages};
use broker::domain::client_registry::{ClientNotConnected, QueueMessageError};

#[test]
fn queued_message_can_be_taken_for_its_recipient() {
    let recipient = a_client_id();
    let mut client_registry = a_client_registry().without_messages(recipient).build();
    let message = a_message().build().into();

    client_registry
        .queue_message_for_client(recipient, &message)
        .expect("the recipient mailbox has capacity");
    let received = client_registry
        .take_next_message_for_client(recipient)
        .unwrap()
        .expect("a message was queued for this recipient");

    assert_eq!(received.payload.as_slice(), a_payload());
}

#[test]
fn client_registry_reports_a_disconnected_client_when_reading_its_mailbox() {
    let mut client_registry = a_client_registry().build();

    drop(client_registry.disconnect_with_reason(
        a_client_id(),
        broker::domain::client::ClientDisconnectReason::Disconnected,
    ));
    let message = client_registry.take_next_message_for_client(a_client_id());

    assert!(matches!(message, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[test]
fn reconnected_client_starts_with_an_empty_mailbox() {
    let mut client_registry = a_client_registry().build();

    drop(client_registry.disconnect_with_reason(
        a_client_id(),
        broker::domain::client::ClientDisconnectReason::Disconnected,
    ));
    client_registry.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let message = client_registry.take_next_message_for_client(a_client_id());

    assert!(matches!(message, Ok(None)));
}

#[test]
fn queueing_for_a_disconnected_client_reports_its_id() {
    let mut client_registry = a_client_registry().build();
    let message = a_message().build().into();
    drop(client_registry.disconnect_with_reason(
        a_client_id(),
        broker::domain::client::ClientDisconnectReason::Disconnected,
    ));

    let result = client_registry.queue_message_for_client(a_client_id(), &message);

    assert_eq!(
        result,
        Err(QueueMessageError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn a_full_mailbox_reports_the_recipient_id() {
    let mut client_registry = a_client_registry()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .build();
    let message = a_message().with_payload(another_payload()).build().into();

    let result = client_registry.queue_message_for_client(a_client_id(), &message);

    assert_eq!(result, Err(QueueMessageError::MailboxFull(a_client_id())));
}

#[test]
fn a_full_mailbox_preserves_the_queued_message() {
    let pending_message = Arc::new(a_message().build());
    let mut client_registry = a_client_registry()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .with_queued_message(a_client_id(), Arc::clone(&pending_message))
        .build();
    let rejected_message = a_message().with_payload(another_payload()).build().into();

    client_registry
        .queue_message_for_client(a_client_id(), &rejected_message)
        .expect_err("the mailbox is full");
    let received = client_registry
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .expect("the original message remains queued");
    let remaining = client_registry
        .take_next_message_for_client(a_client_id())
        .unwrap();

    assert!(Arc::ptr_eq(&received, &pending_message));
    assert!(remaining.is_none());
}

#[test]
fn taking_a_message_frees_mailbox_capacity_for_the_rejected_message() {
    let rejected_message = Arc::new(a_message().with_payload(another_payload()).build());
    let mut client_registry = a_client_registry()
        .with_client_capacity(a_client_id(), capacity_for_one_message())
        .build();
    client_registry
        .queue_message_for_client(a_client_id(), &rejected_message)
        .expect_err("the mailbox is full");

    client_registry
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .expect("the first message is pending");
    client_registry
        .queue_message_for_client(a_client_id(), &rejected_message)
        .expect("taking the first message freed capacity");
    let received = client_registry
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .expect("the retried message is queued");
    let remaining = client_registry
        .take_next_message_for_client(a_client_id())
        .unwrap();

    assert!(Arc::ptr_eq(&received, &rejected_message));
    assert!(remaining.is_none());
}
