use crate::fixtures::client::a_client;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;

#[test]
fn client_returns_the_message_queued_for_delivery() {
    let mut client = a_client();
    let message = a_message().with_payload(a_payload()).build();

    client.queue_for_delivery(message.into());

    let next = client
        .take_next_message_for_delivery()
        .expect("a message was queued for delivery");

    assert_eq!(next.payload.as_slice(), a_payload());
}
