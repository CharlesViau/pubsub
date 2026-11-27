use crate::fixtures::mailbox::a_mailbox;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{a_topic_id, another_topic_id, capacity_for_two_messages};
use std::num::NonZeroUsize;
use std::sync::Arc;

const ONE_MESSAGE: NonZeroUsize = NonZeroUsize::new(1).unwrap();
const TWO_MESSAGES: NonZeroUsize = NonZeroUsize::new(2).unwrap();

#[test]
fn a_batch_preserves_mailbox_order_across_topics() {
    let mut mailbox = a_mailbox()
        .with_messages([
            a_message().build().into(),
            a_message().with_topic_id(another_topic_id()).build().into(),
        ])
        .build();

    let batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let (messages, _receipt) = batch.into_parts();
    let topics: Vec<_> = messages.iter().map(|message| message.topic_id()).collect();

    assert_eq!(topics, [a_topic_id(), another_topic_id()]);
}

#[test]
fn a_batch_respects_the_requested_limit() {
    let mut mailbox = a_mailbox()
        .with_messages([a_message().build().into(), a_message().build().into()])
        .build();

    let batch = mailbox
        .next_delivery_batch(None, ONE_MESSAGE)
        .unwrap()
        .unwrap();
    let (messages, _receipt) = batch.into_parts();

    assert_eq!(messages.len(), ONE_MESSAGE.get());
}

#[test]
fn a_batch_shares_the_original_message() {
    let message = Arc::new(a_message().build());
    let mut mailbox = a_mailbox().with_message(Arc::clone(&message)).build();

    let batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let (messages, _receipt) = batch.into_parts();

    assert!(Arc::ptr_eq(&messages[0], &message));
}

#[test]
fn a_full_batch_retains_capacity_except_for_one_in_flight_allowance() {
    let mut mailbox = a_mailbox()
        .with_messages([a_message().build().into(), a_message().build().into()])
        .build();
    let batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let rejected = Arc::new(a_message().with_payload(another_payload()).build());

    mailbox.enqueue(a_message().build().into()).unwrap();
    let result = mailbox.enqueue(Arc::clone(&rejected)).unwrap_err();
    drop(batch);

    assert!(Arc::ptr_eq(&result, &rejected));
}

#[test]
fn completing_a_batch_returns_the_next_pending_messages() {
    let mut mailbox = a_mailbox().build();
    let batch = mailbox
        .next_delivery_batch(None, ONE_MESSAGE)
        .unwrap()
        .unwrap();
    let (_, receipt) = batch.into_parts();
    mailbox
        .enqueue(a_message().with_payload(another_payload()).build().into())
        .unwrap();

    let next = mailbox
        .next_delivery_batch(Some(receipt), TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let (messages, _receipt) = next.into_parts();

    assert_eq!(messages[0].payload(), another_payload());
}

#[test]
fn completing_the_last_batch_restores_all_pending_capacity() {
    let mut mailbox = a_mailbox()
        .with_messages([a_message().build().into(), a_message().build().into()])
        .build();
    let batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let (_, receipt) = batch.into_parts();

    let next = mailbox
        .next_delivery_batch(Some(receipt), TWO_MESSAGES)
        .unwrap();
    let accepted: Vec<_> = (0..capacity_for_two_messages())
        .map(|_| mailbox.enqueue(a_message().build().into()).is_ok())
        .collect();

    assert!(next.is_none());
    assert!(accepted.into_iter().all(|accepted| accepted));
}

#[test]
fn taking_another_batch_requires_the_previous_receipt() {
    let mut mailbox = a_mailbox().build();
    let _batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();

    let result = mailbox.next_delivery_batch(None, TWO_MESSAGES);

    assert!(result.is_err());
}

#[test]
fn dropping_a_batch_does_not_release_its_reservation() {
    let mut mailbox = a_mailbox()
        .with_messages([a_message().build().into(), a_message().build().into()])
        .build();
    let batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();

    drop(batch);
    mailbox.enqueue(a_message().build().into()).unwrap();
    let accepted = mailbox.enqueue(a_message().build().into()).is_ok();

    assert!(!accepted);
}

#[test]
fn a_foreign_receipt_cannot_release_a_batch() {
    let mut first = a_mailbox().build();
    let mut second = a_mailbox().build();
    let first_batch = first
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let (_, foreign_receipt) = first_batch.into_parts();
    let _second_batch = second
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();

    let result = second.next_delivery_batch(Some(foreign_receipt), TWO_MESSAGES);

    assert!(result.is_err());
}

#[test]
fn an_empty_mailbox_does_not_start_a_batch() {
    let mut mailbox = a_mailbox().without_messages().build();

    let empty = mailbox.next_delivery_batch(None, TWO_MESSAGES).unwrap();
    mailbox.enqueue(a_message().build().into()).unwrap();
    let batch = mailbox
        .next_delivery_batch(None, TWO_MESSAGES)
        .unwrap()
        .unwrap();
    let (messages, _receipt) = batch.into_parts();

    assert!(empty.is_none());
    assert_eq!(messages[0].payload(), a_payload());
}
