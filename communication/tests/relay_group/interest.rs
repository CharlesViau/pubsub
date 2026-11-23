use crate::relay_group::interest::Interest;
use crate::{ClientId, Delivery, DisconnectReason, PresenceEvent, TopicId};
use protocol::ConnectedClient;

const A_TOPIC: TopicId = TopicId(7);
const ANOTHER_TOPIC: TopicId = TopicId(8);
const A_CLIENT: ClientId = ClientId(42);
const ANOTHER_CLIENT: ClientId = ClientId(43);

fn a_departure_of(client_id: ClientId) -> Vec<u8> {
    PresenceEvent::Disconnected {
        client_id,
        reason: DisconnectReason::Closed,
    }
    .encode()
    .unwrap()
}

fn an_arrival_of(client_id: ClientId) -> Vec<u8> {
    PresenceEvent::Connected(ConnectedClient {
        client_id,
        issuer: "https://identity.example.test",
        subject: "alice",
        expires_at_unix_seconds: 0,
    })
    .encode()
    .unwrap()
}

/// An interest in which `A_CLIENT` is the only subscriber of `A_TOPIC`.
fn an_interest_in_a_topic() -> Interest {
    let interest = Interest::default();
    interest.subscribed(A_CLIENT, A_TOPIC);
    interest
}

#[test]
fn a_topic_concerns_a_relay_from_its_first_subscriber_to_its_last() {
    let interest = Interest::default();

    let before = interest.concerns(A_TOPIC);
    interest.subscribed(A_CLIENT, A_TOPIC);
    interest.subscribed(ANOTHER_CLIENT, A_TOPIC);
    let with_two = interest.concerns(A_TOPIC);
    interest.unsubscribed(A_CLIENT, A_TOPIC);
    let with_one = interest.concerns(A_TOPIC);
    interest.unsubscribed(ANOTHER_CLIENT, A_TOPIC);
    let after = interest.concerns(A_TOPIC);

    assert_eq!(
        [before, with_two, with_one, after],
        [false, true, true, false]
    );
}

#[test]
fn only_the_first_record_of_a_subscription_is_new() {
    let interest = Interest::default();

    let records = [
        interest.subscribed(A_CLIENT, A_TOPIC),
        interest.subscribed(A_CLIENT, A_TOPIC),
    ];

    assert_eq!(records, [true, false]);
}

#[test]
fn a_client_the_relay_reports_as_gone_is_forgotten_on_every_topic() {
    let interest = an_interest_in_a_topic();
    interest.subscribed(A_CLIENT, ANOTHER_TOPIC);
    interest.subscribed(ANOTHER_CLIENT, ANOTHER_TOPIC);
    let departure = a_departure_of(A_CLIENT);

    interest.heard(&Delivery::new(TopicId::PRESENCE, &departure).sent_by(ClientId::RELAY));

    assert_eq!(
        [interest.concerns(A_TOPIC), interest.concerns(ANOTHER_TOPIC)],
        [false, true]
    );
}

#[test]
fn only_a_departure_announced_by_the_relay_on_the_presence_topic_is_believed() {
    let interest = an_interest_in_a_topic();
    let (departure, arrival) = (a_departure_of(A_CLIENT), an_arrival_of(A_CLIENT));

    interest.heard(&Delivery::new(ANOTHER_TOPIC, &departure).sent_by(ClientId::RELAY));
    interest.heard(&Delivery::new(TopicId::PRESENCE, &departure).sent_by(ANOTHER_CLIENT));
    interest.heard(&Delivery::new(TopicId::PRESENCE, &arrival).sent_by(ClientId::RELAY));
    interest
        .heard(&Delivery::new(TopicId::PRESENCE, b"not a presence event").sent_by(ClientId::RELAY));

    assert!(interest.concerns(A_TOPIC));
}

#[test]
fn a_removed_topic_no_longer_concerns_the_relay() {
    let interest = an_interest_in_a_topic();

    interest.topic_removed(A_TOPIC);

    assert!(!interest.concerns(A_TOPIC));
}
