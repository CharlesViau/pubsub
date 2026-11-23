use super::{ClientAddress, RelayId};
use crate::{ClientId, Delivery, ReceiveError, Reliability, TopicId};

/// What a game server hears from its relays.
#[derive(Debug)]
pub enum RelayGroupEvent {
    Delivery(GroupDelivery),
    /// The connection to a relay ended. No presence event will follow for
    /// the players of that relay: the game server must treat all of them as
    /// gone.
    RelayLost {
        relay: RelayId,
        error: ReceiveError,
    },
}

/// A delivery together with the relay it arrived from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupDelivery {
    pub relay: RelayId,
    pub topic_id: TopicId,
    /// The publishing connection on `relay`; [`ClientId::RELAY`] when the
    /// relay itself is the sender, as for presence events.
    pub sender: ClientId,
    pub reliability: Reliability,
    pub payload: Vec<u8>,
}

impl GroupDelivery {
    pub(super) fn arriving_from(relay: RelayId, delivery: Delivery<'_>) -> Self {
        Self {
            relay,
            topic_id: delivery.topic_id,
            sender: delivery.sender,
            reliability: delivery.reliability,
            payload: delivery.payload.to_vec(),
        }
    }

    /// Who published this, or `None` when the relay itself did.
    pub fn sender_address(&self) -> Option<ClientAddress> {
        (self.sender != ClientId::RELAY).then(|| self.address_of(self.sender))
    }

    /// Names a client of the relay this delivery arrived from, such as the
    /// client a presence event is about.
    pub fn address_of(&self, client: ClientId) -> ClientAddress {
        ClientAddress {
            relay: self.relay,
            client,
        }
    }
}
