use crate::domain::client::{ClientDisconnectReason, ClientId};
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

pub(crate) struct Presence {
    pub topic_id: TopicId,
    pub encoder: Box<dyn PresenceEncoder>,
}
