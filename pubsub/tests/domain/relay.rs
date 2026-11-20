use crate::fixtures::client::a_client_id;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::relay::{a_relay, an_empty_relay};
use pubsub::relay::ClientNotConnected;

#[test]
fn queued_message_can_be_taken_for_its_recipient() -> Result<(), ClientNotConnected> {
    let mut relay = an_empty_relay();
    let recipient = a_client_id();
    let message = a_message().with_payload(a_payload()).build().into();
    relay.on_client_connected(recipient);

    relay.queue_message_for_client(recipient, &message)?;

    let received = relay
        .take_next_message_for_client(recipient)?
        .expect("a message was queued for this recipient");

    assert_eq!(received.payload.as_slice(), a_payload());
    Ok(())
}

#[test]
fn relay_reports_a_disconnected_client_when_reading_its_mailbox() {
    let mut relay = a_relay().with_connected_client(a_client_id()).build();

    relay.on_client_disconnected(a_client_id());

    let error = relay
        .take_next_message_for_client(a_client_id())
        .expect_err("the client has disconnected");

    assert_eq!(error, ClientNotConnected(a_client_id()));
}
#[test]
fn reconnected_client_starts_with_an_empty_mailbox() -> Result<(), ClientNotConnected> {
    let client_id = a_client_id();
    let mut relay = a_relay().with_connected_client(client_id).build();
    let pending_message = a_message().build().into();
    relay.queue_message_for_client(client_id, &pending_message)?;

    relay.on_client_disconnected(client_id);
    relay.on_client_connected(client_id);

    assert!(relay.take_next_message_for_client(client_id)?.is_none());
    Ok(())
}
