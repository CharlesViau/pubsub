use crate::domain::client::{ClientDisconnectReason, ClientId};
use crate::domain::message::{Message, Reliability, WireFrame};
use crate::domain::topic::TopicId;
use authentication::AuthenticatedIdentity;

/// What the broker tells presence subscribers about authenticated players.
#[derive(Debug, Clone, Copy)]
pub enum PresenceNotice<'a> {
    Connected {
        client_id: ClientId,
        identity: &'a AuthenticatedIdentity,
    },
    Disconnected {
        client_id: ClientId,
        reason: ClientDisconnectReason,
    },
}

/// Turns a notice into the payload delivered on the presence topic.
///
/// The broker does not know the wire format, so its host provides the
/// encoding. Returning `None` skips the notice.
pub trait PresenceEncoder: Send {
    fn encode(&self, notice: PresenceNotice<'_>) -> Option<Vec<u8>>;
}

/// Announces players to the clients subscribed to the presence topic.
pub(crate) struct Presence {
    topic_id: TopicId,
    encoder: Box<dyn PresenceEncoder>,
}

impl Presence {
    pub(crate) fn new(topic_id: TopicId, encoder: Box<dyn PresenceEncoder>) -> Self {
        Self { topic_id, encoder }
    }

    pub(crate) fn topic_id(&self) -> TopicId {
        self.topic_id
    }

    /// The message that tells subscribers about `notice`, unless the host
    /// chooses not to encode it.
    pub(crate) fn announcement(&self, notice: PresenceNotice<'_>) -> Option<Message> {
        Some(Message {
            topic_id: self.topic_id,
            sender: None,
            wire_frame: WireFrame::default(),
            reliability: Reliability::Reliable,
            payload: self.encoder.encode(notice)?,
        })
    }
}
