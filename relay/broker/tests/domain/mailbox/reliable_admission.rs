use crate::fixtures::mailbox::a_mailbox;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::topic::capacity_for_one_message;
use broker::Reliability::{Reliable, Unreliable};
use std::num::NonZeroUsize;
use std::sync::Arc;

#[test]
fn a_reliable_replacement_evicts_only_the_oldest_pending_unreliable_message() {
    let messages = [Reliable, Unreliable, Reliable, Unreliable]
        .map(|reliability| Arc::new(a_message().with_reliability(reliability).build()));
    let mut mailbox = a_mailbox()
        .with_capacity(messages.len())
        .with_messages(messages.iter().cloned())
        .build();
    let reliable = Arc::new(a_message().build());

    let result = mailbox.enqueue(reliable.clone());
    let expected = [&messages[0], &messages[2], &messages[3], &reliable];
    let preserved = expected.map(|expected| {
        mailbox
            .dequeue()
            .is_some_and(|received| Arc::ptr_eq(&received, expected))
    });

    assert_eq!(
        (
            matches!(result, Ok(false)),
            preserved,
            mailbox.dequeue().is_none()
        ),
        (true, [true; 4], true)
    );
}

#[test]
fn a_reliable_replacement_preserves_reserved_messages_and_the_capacity_limit() {
    let reserved = Arc::new(a_message().with_reliability(Unreliable).build());
    let retained = Arc::new(a_message().build());
    let mut mailbox = a_mailbox().with_message(reserved.clone()).build();
    let batch = mailbox
        .next_delivery_batch(None, NonZeroUsize::MIN)
        .unwrap()
        .unwrap();
    let (in_flight, receipt) = batch.into_parts();
    mailbox
        .enqueue(a_message().with_reliability(Unreliable).build().into())
        .unwrap();
    mailbox.enqueue(retained.clone()).unwrap();
    let replacement = Arc::new(a_message().build());
    let excess = Arc::new(a_message().build());

    let admitted = mailbox.enqueue(replacement.clone());
    let rejected = mailbox.enqueue(excess.clone());
    let batch = mailbox
        .next_delivery_batch(Some(receipt), NonZeroUsize::new(2).unwrap())
        .unwrap()
        .unwrap();
    let (pending, _) = batch.into_parts();

    assert_eq!(
        (
            matches!(admitted, Ok(false)),
            rejected.is_err_and(|message| Arc::ptr_eq(&message, &excess)),
            in_flight.len() == 1 && Arc::ptr_eq(&in_flight[0], &reserved),
            pending.len() == 2
                && Arc::ptr_eq(&pending[0], &retained)
                && Arc::ptr_eq(&pending[1], &replacement),
        ),
        (true, true, true, true)
    );
}

#[test]
fn unreliable_admission_does_not_replace_a_pending_message_when_full() {
    let pending = Arc::new(a_message().with_reliability(Unreliable).build());
    let mut mailbox = a_mailbox()
        .with_capacity(capacity_for_one_message())
        .with_message(pending.clone())
        .build();
    let incoming = Arc::new(a_message().with_reliability(Unreliable).build());

    let result = mailbox.enqueue(incoming.clone());
    let preserved = mailbox.dequeue();

    assert_eq!(
        (
            result.is_err_and(|message| Arc::ptr_eq(&message, &incoming)),
            preserved.is_some_and(|message| Arc::ptr_eq(&message, &pending)),
            mailbox.dequeue().is_none(),
        ),
        (true, true, true)
    );
}
