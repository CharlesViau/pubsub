//! A broker set up the way a relay hosts a game: one service, a presence
//! topic, a reserved range, and a direct-message topic.

use crate::fixtures::authentication::an_authenticated_identity;
use crate::fixtures::client_connection::{
    RecordingConnection, a_client_connection, an_open_connection,
};
use std::convert::Infallible;
use std::sync::Arc;

use broker::{
    Broker, BrokerSettings, Client, ClientId, ClientRole, Message, MessageEncoder, PresenceEncoder,
    PresenceNotice, Reliability, TopicId,
};
use bytes::Bytes;

pub const SERVICE: ClientId = ClientId(1);
pub const PLAYER: ClientId = ClientId(2);
pub const ANOTHER_PLAYER: ClientId = ClientId(3);
pub const ANOTHER_SERVICE: ClientId = ClientId(4);
/// An identifier no client ever connects with.
pub const NOBODY: ClientId = ClientId(99);
pub const A_TOPIC: TopicId = TopicId(10);
pub const A_RUNTIME_TOPIC: TopicId = TopicId(11);
pub const FIRST_RESERVED: TopicId = TopicId(1_000);
pub const DIRECT: TopicId = TopicId(1_001);
pub const PRESENCE: TopicId = TopicId(1_002);
pub const MAILBOX_CAPACITY: usize = 4;
pub const TOPIC_LIMIT: usize = 3;

/// Renders notices as text so the assertions read like a log.
pub struct TextPresence;

impl PresenceEncoder for TextPresence {
    fn encode(&self, notice: PresenceNotice<'_>) -> Option<Vec<u8>> {
        let text = match notice {
            PresenceNotice::Connected {
                client_id,
                identity,
            } => format!("+{}:{}", client_id.0, identity.subject()),
            PresenceNotice::Disconnected { client_id, reason } => {
                format!("-{}:{reason:?}", client_id.0)
            }
        };
        Some(text.into_bytes())
    }
}

pub fn a_game_broker() -> Broker {
    let mut broker = Broker::with_settings(BrokerSettings {
        first_reserved_topic: Some(FIRST_RESERVED),
        direct_topic: Some(DIRECT),
        max_topics: TOPIC_LIMIT,
        ..BrokerSettings::default()
    });
    broker.enable_presence(PRESENCE, Box::new(TextPresence));
    broker.register_topic(A_TOPIC, MAILBOX_CAPACITY);
    connect_service(&mut broker, SERVICE);
    broker
}

pub fn connect_service(broker: &mut Broker, client_id: ClientId) {
    assert!(broker.register_client(Client::new_with_connection(
        client_id,
        ClientRole::Service,
        MAILBOX_CAPACITY,
        an_open_connection(),
    )));
}

pub fn connect_player(broker: &mut Broker, client_id: ClientId) {
    assert!(
        broker.register_client(Client::new_authenticated_with_connection(
            client_id,
            an_authenticated_identity(),
            MAILBOX_CAPACITY,
            an_open_connection(),
        ))
    );
}

/// Connects a player and hands back its connection, which records how the
/// broker closes it.
pub fn connect_player_recording_its_connection(
    broker: &mut Broker,
    client_id: ClientId,
) -> Arc<RecordingConnection> {
    let connection = a_client_connection();
    assert!(
        broker.register_client(Client::new_authenticated_with_connection(
            client_id,
            an_authenticated_identity(),
            MAILBOX_CAPACITY,
            connection.clone(),
        ))
    );
    connection
}

pub fn a_message(topic_id: TopicId, reliability: Reliability) -> Message {
    Message::new(topic_id, reliability, b"payload".to_vec())
}

pub struct GameMessageEncoder;

impl MessageEncoder for GameMessageEncoder {
    type Error = Infallible;

    fn encode(&self, message: &Message) -> Result<Bytes, Self::Error> {
        Ok(encoded_message(
            message.topic_id(),
            message.sender(),
            message.reliability(),
            message.payload(),
        ))
    }

    fn validate_frame(&self, _: &[u8]) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub fn encoded_message(
    topic: TopicId,
    sender: Option<ClientId>,
    reliability: Reliability,
    payload: &[u8],
) -> Bytes {
    Bytes::from(format!("{topic:?}:{sender:?}:{reliability:?}:{payload:?}"))
}

/// A message its host has already encoded, as sent by `sender` on `topic_id`.
pub fn a_message_encoded_for(topic_id: TopicId, sender: ClientId) -> Message {
    let message = a_message(topic_id, Reliability::Reliable).with_sender(sender);
    message.encoded_with(&GameMessageEncoder).unwrap();
    message
}

/// The encoded form each message waiting for `client_id` still carries.
pub fn frames_received(broker: &mut Broker, client_id: ClientId) -> Vec<Bytes> {
    std::iter::from_fn(|| broker.take_next_message_for_client(client_id).ok()?)
        .map(|message| message.encoded_with(&GameMessageEncoder).unwrap())
        .collect()
}

pub fn dispatch(broker: &mut Broker, topic_id: TopicId) {
    while broker
        .dispatch_next_topic_message(topic_id)
        .unwrap()
        .is_some()
    {}
}

/// Everything waiting for `client_id`, as (topic, sender, payload text).
pub fn received(
    broker: &mut Broker,
    client_id: ClientId,
) -> Vec<(TopicId, Option<ClientId>, String)> {
    std::iter::from_fn(|| broker.take_next_message_for_client(client_id).ok()?)
        .map(|message| {
            (
                message.topic_id(),
                message.sender(),
                String::from_utf8_lossy(message.payload()).into_owned(),
            )
        })
        .collect()
}

pub fn is_connected(broker: &mut Broker, client_id: ClientId) -> bool {
    broker.take_next_message_for_client(client_id).is_ok()
}
