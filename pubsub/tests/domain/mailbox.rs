use crate::fixtures::mailbox::an_empty_mailbox;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;

#[test]
fn dequeue_returns_the_enqueued_message() {
    let mut mailbox = an_empty_mailbox();
    let message = a_message().with_payload(a_payload()).build();
    mailbox.enqueue(message.into());

    let received = mailbox.dequeue().expect("one message was enqueued");

    assert_eq!(received.payload.as_slice(), a_payload());
}
