use crate::schema::ClientId;
use crate::{DecodeError, EncodeError};
use serde::{Deserialize, Serialize};

/// Payload of the deliveries the relay publishes on [`crate::TopicId::PRESENCE`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresenceEvent<'a> {
    Connected(#[serde(borrow)] ConnectedClient<'a>),
    Disconnected {
        client_id: ClientId,
        reason: DisconnectReason,
    },
}

/// A player connection together with the identity the relay verified for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectedClient<'a> {
    pub client_id: ClientId,
    pub issuer: &'a str,
    pub subject: &'a str,
    pub expires_at_unix_seconds: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DisconnectReason {
    Closed,
    ResynchronizationRequired,
    /// A service asked the relay to disconnect the player.
    DisconnectedByService,
}

impl<'a> PresenceEvent<'a> {
    pub fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        postcard::to_stdvec(self).map_err(EncodeError::Serialization)
    }

    pub fn decode(payload: &'a [u8]) -> Result<Self, DecodeError> {
        let (event, trailing_bytes) =
            postcard::take_from_bytes::<Self>(payload).map_err(DecodeError::InvalidMessage)?;
        if !trailing_bytes.is_empty() {
            return Err(DecodeError::InvalidLength);
        }
        Ok(event)
    }
}
