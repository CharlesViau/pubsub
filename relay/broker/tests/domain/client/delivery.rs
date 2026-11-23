use crate::fixtures::client::a_client;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::another_payload;
use crate::fixtures::topic::capacity_for_one_message;
use broker::domain::client::QueueDeliveryError;
use std::sync::Arc;

#[test]
fn a_full_client_returns_the_original_message_with_a_mailbox_full_error() {
    let mut client = a_client().with_capacity(capacity_for_one_message()).build();
    let message = Arc::new(a_message().with_payload(another_payload()).build());

    let error = client.queue_for_delivery(Arc::clone(&message)).unwrap_err();

    assert!(matches!(error,
        QueueDeliveryError::MailboxFull(returned) if Arc::ptr_eq(&returned, &message)
    ));
}

#[test]
fn rejecting_a_delivery_preserves_the_original_queued_message() {
    let queued = Arc::new(a_message().build());
    let mut client = a_client()
        .with_capacity(capacity_for_one_message())
        .with_message(Arc::clone(&queued))
        .build();

    let _ = client.queue_for_delivery(a_message().with_payload(another_payload()).build().into());
    let delivered = client.take_next_message_for_delivery().unwrap();

    assert!(Arc::ptr_eq(&delivered, &queued));
}

#[test]
fn retrying_a_returned_message_after_freeing_capacity_delivers_it_once() {
    let mut client = a_client().with_capacity(capacity_for_one_message()).build();
    let message = Arc::new(a_message().with_payload(another_payload()).build());
    let returned = client
        .queue_for_delivery(Arc::clone(&message))
        .unwrap_err()
        .into_message();
    client.take_next_message_for_delivery().unwrap();

    client.queue_for_delivery(returned).unwrap();
    let delivered = client.take_next_message_for_delivery().unwrap();
    let next = client.take_next_message_for_delivery();

    assert!(Arc::ptr_eq(&delivered, &message) && next.is_none());
}
