mod authentication;
mod client_subscription;
mod direct_message;
mod disconnection;
mod presence;
mod publication_permission;
mod topic_management;

pub use authentication::{AuthenticationRejection, AuthenticationRequest};
pub use client_subscription::ClientSubscription;
pub use direct_message::DirectMessage;
pub use disconnection::DisconnectRejection;
pub use presence::{ConnectedClient, DisconnectReason, PresenceEvent};
pub use publication_permission::{PublicationPermission, PublicationPermissionRejection};
use serde::{Deserialize, Serialize};
pub use topic_management::TopicRejection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RequestId(pub u64);

impl RequestId {
    pub const UNSOLICITED: Self = Self(0);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TopicId(pub u32);

impl TopicId {
    /// Identifiers from this value upward belong to the relay and cannot be
    /// created, removed or published to by clients.
    pub const FIRST_RESERVED: Self = Self(u32::MAX - 255);
    /// Messages addressed to a single client are delivered on this topic.
    pub const DIRECT: Self = Self(u32::MAX - 1);
    /// Services subscribe to this topic to receive [`PresenceEvent`]s.
    pub const PRESENCE: Self = Self(u32::MAX);

    pub const fn is_reserved(self) -> bool {
        self.0 >= Self::FIRST_RESERVED.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientId(pub u64);

impl ClientId {
    /// Sender of deliveries that the relay itself originates.
    pub const RELAY: Self = Self(0);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publish<'a> {
    pub topic_id: TopicId,
    pub reliability: Reliability,
    #[serde(borrow, with = "serde_bytes")]
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery<'a> {
    pub topic_id: TopicId,
    /// Connection that published the message, stamped by the relay from the
    /// authenticated connection; [`ClientId::RELAY`] for relay-originated ones.
    pub sender: ClientId,
    pub reliability: Reliability,
    #[serde(borrow, with = "serde_bytes")]
    pub payload: &'a [u8],
}

impl<'a> Delivery<'a> {
    /// A reliable delivery of `payload` on `topic_id`, originated by the relay.
    pub const fn new(topic_id: TopicId, payload: &'a [u8]) -> Self {
        Self {
            topic_id,
            sender: ClientId::RELAY,
            reliability: Reliability::Reliable,
            payload,
        }
    }

    /// The same delivery, published by the connection `sender`.
    pub const fn sent_by(mut self, sender: ClientId) -> Self {
        self.sender = sender;
        self
    }

    pub const fn with_reliability(mut self, reliability: Reliability) -> Self {
        self.reliability = reliability;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublishRejection {
    TopicNotRegistered,
    TopicQueueFull,
    BrokerBusy,
    Unauthorized,
    ClientNotConnected,
    RateLimited,
    /// The publication fits in a frame, but its delivery would not: the
    /// relay adds the sender in front of the payload.
    TooLarge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubscriptionRejection {
    TopicNotRegistered,
    BrokerBusy,
    Unauthorized,
    ClientNotConnected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Packet<'a> {
    Publish(#[serde(borrow)] Publish<'a>),
    PublishAccepted,
    PublishRejected(PublishRejection),
    Subscribe(TopicId),
    SubscribeAccepted,
    SubscribeRejected(SubscriptionRejection),
    Unsubscribe(TopicId),
    UnsubscribeAccepted,
    UnsubscribeRejected(SubscriptionRejection),
    Delivery(#[serde(borrow)] Delivery<'a>),
    Authenticate(#[serde(borrow)] AuthenticationRequest<'a>),
    AuthenticationAccepted(ClientId),
    AuthenticationRejected(AuthenticationRejection),
    GrantPublication(PublicationPermission),
    PublicationGranted,
    GrantPublicationRejected(PublicationPermissionRejection),
    RevokePublication(PublicationPermission),
    PublicationRevoked,
    RevokePublicationRejected(PublicationPermissionRejection),
    SubscribeClient(ClientSubscription),
    ClientSubscribed,
    SubscribeClientRejected(SubscriptionRejection),
    UnsubscribeClient(ClientSubscription),
    ClientUnsubscribed,
    UnsubscribeClientRejected(SubscriptionRejection),
    SendToClient(#[serde(borrow)] DirectMessage<'a>),
    CreateTopic(TopicId),
    TopicCreated,
    CreateTopicRejected(TopicRejection),
    RemoveTopic(TopicId),
    TopicRemoved,
    RemoveTopicRejected(TopicRejection),
    /// A service asks the relay to disconnect a player.
    DisconnectClient(ClientId),
    ClientDisconnected,
    DisconnectClientRejected(DisconnectRejection),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frame<'a> {
    pub request_id: RequestId,
    #[serde(borrow)]
    pub packet: Packet<'a>,
}

impl<'a> Frame<'a> {
    pub fn delivery(delivery: Delivery<'a>) -> Self {
        Self {
            request_id: RequestId::UNSOLICITED,
            packet: Packet::Delivery(delivery),
        }
    }
}
