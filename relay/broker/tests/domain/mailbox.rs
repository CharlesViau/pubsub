mod delivery_batches;
mod reliable_admission;

use crate::fixtures::mailbox::a_mailbox;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{capacity_for_no_messages, capacity_for_one_message};
use std::sync::Arc;

#[test]
fn dequeue_returns_the_enqueued_message() {
    let mut mailbox = a_mailbox().build();

    let received = mailbox.dequeue().expect("one message was enqueued");

    assert_eq!(received.payload.as_slice(), a_payload());
}

#[test]
fn dequeue_preserves_insertion_order_within_capacity() {
    let mut mailbox = a_mailbox()
        .with_messages([
            a_message().build().into(),
            a_message().with_payload(another_payload()).build().into(),
        ])
        .build();

    let first = mailbox.dequeue().expect("the first message was enqueued");
    let second = mailbox.dequeue().expect("the second message was enqueued");
    let received_payloads = [first.payload.as_slice(), second.payload.as_slice()];

    assert_eq!(received_payloads, [a_payload(), another_payload()]);
}

#[test]
fn dequeue_consumes_each_enqueued_message() {
    let mut mailbox = a_mailbox()
        .with_messages([
            a_message().build().into(),
            a_message().with_payload(another_payload()).build().into(),
        ])
        .build();

    mailbox.dequeue().expect("the first message was enqueued");
    mailbox.dequeue().expect("the second message was enqueued");
    let remaining = mailbox.dequeue();

    assert!(remaining.is_none());
}

#[test]
fn a_full_mailbox_returns_the_same_rejected_message() {
    let mut mailbox = a_mailbox()
        .with_capacity(capacity_for_one_message())
        .build();
    let message = Arc::new(a_message().with_payload(another_payload()).build());

    let rejected = mailbox
        .enqueue(Arc::clone(&message))
        .expect_err("the mailbox is full");

    assert!(Arc::ptr_eq(&rejected, &message));
}

#[test]
fn a_full_mailbox_preserves_the_queued_message() {
    let queued_message = Arc::new(a_message().build());
    let mut mailbox = a_mailbox()
        .with_capacity(capacity_for_one_message())
        .with_message(Arc::clone(&queued_message))
        .build();
    let next_message = a_message().with_payload(another_payload()).build().into();

    mailbox
        .enqueue(next_message)
        .expect_err("the mailbox is full");
    let received = mailbox.dequeue().expect("the queued message is preserved");

    assert!(Arc::ptr_eq(&received, &queued_message));
}

#[test]
fn dequeue_frees_capacity_for_the_rejected_message() {
    let mut mailbox = a_mailbox()
        .with_capacity(capacity_for_one_message())
        .build();
    let message = Arc::new(a_message().with_payload(another_payload()).build());
    let rejected = mailbox
        .enqueue(Arc::clone(&message))
        .expect_err("the mailbox is full");

    mailbox.dequeue().expect("the first message is pending");
    mailbox.enqueue(rejected).expect("dequeue freed capacity");
    let received = mailbox.dequeue().expect("the retried message was enqueued");
    let remaining = mailbox.dequeue();

    assert!(Arc::ptr_eq(&received, &message));
    assert!(remaining.is_none());
}

#[test]
fn zero_capacity_returns_the_same_rejected_message() {
    let mut mailbox = a_mailbox()
        .with_capacity(capacity_for_no_messages())
        .without_messages()
        .build();
    let message = Arc::new(a_message().build());

    let rejected = mailbox
        .enqueue(Arc::clone(&message))
        .expect_err("a mailbox with zero capacity rejects every message");

    assert!(Arc::ptr_eq(&rejected, &message));
}

#[test]
fn zero_capacity_keeps_the_mailbox_empty() {
    let mut mailbox = a_mailbox()
        .with_capacity(capacity_for_no_messages())
        .without_messages()
        .build();
    let message = a_message().build().into();

    mailbox
        .enqueue(message)
        .expect_err("a mailbox with zero capacity rejects every message");
    let remaining = mailbox.dequeue();

    assert!(remaining.is_none());
}
