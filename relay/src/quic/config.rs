mod error;
mod validation;

use super::RequestTimeouts;
use crate::presence::WirePresenceEncoder;
pub use crate::request_handler::PublishRateLimit;
use authentication::AuthenticationGateway;
use broker::{Broker, BrokerSettings, TopicId};
use communication::MessageLimits;
pub use communication::quic::ConnectionLimits;
use communication::quic::ServerCommunicationConfig;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub use error::QuicServerConfigError;

pub const DEFAULT_DELIVERY_BATCH_SIZE: usize = 16;
pub const DEFAULT_MAX_TOPICS: usize = 65_536;
const DEFAULT_QUEUE_CAPACITY: usize = 256;
const DEFAULT_MAX_CONNECTIONS: usize = 1024;
/// Clients accept a limited number of incoming streams (100 with the SDK's
/// default transport settings), so the lanes must stay well below that.
pub const MAX_RELIABLE_LANES: usize = 64;

/// Limits that protect the relay from its own clients.
#[derive(Debug, Clone, Copy)]
pub struct RelayLimits {
    /// Topics that may exist at once, counting those created at runtime.
    pub max_topics: NonZeroUsize,
    /// Pending messages for each service connection. Services receive every
    /// player's traffic and the presence snapshot, so they usually need far
    /// more room than a player. `None` uses the client mailbox capacity.
    pub service_mailbox_capacity: Option<NonZeroUsize>,
    /// Publications each player connection may submit. `None` is unlimited.
    /// Services are never limited.
    pub player_publish_rate: Option<PublishRateLimit>,
    /// Streams over which each client's reliable deliveries are spread, by
    /// topic. With one lane every reliable delivery to a client is totally
    /// ordered, and a single lost packet delays all of its topics. With
    /// several, deliveries stay ordered within a topic but a loss only delays
    /// the topics sharing that lane; order across topics is then no longer
    /// guaranteed.
    pub reliable_lanes: NonZeroUsize,
    /// Connections that may be handshaking or waiting to authenticate at the
    /// same time. A connection that never authenticates holds one of these
    /// until its deadline, and only these, so silent connections cannot use
    /// up the slots of authenticated clients. `None` applies no separate cap.
    pub max_pending_connections: Option<NonZeroUsize>,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            max_topics: NonZeroUsize::new(DEFAULT_MAX_TOPICS)
                .expect("the default topic limit is positive"),
            service_mailbox_capacity: None,
            player_publish_rate: None,
            reliable_lanes: NonZeroUsize::MIN,
            max_pending_connections: None,
        }
    }
}

#[cfg(test)]
#[path = "../../tests/quic_config.rs"]
mod tests;

pub struct QuicServerConfig {
    pub authentication: Option<Arc<dyn AuthenticationGateway>>,
    pub command_capacity: NonZeroUsize,
    pub client_mailbox_capacity: NonZeroUsize,
    pub max_connections: NonZeroUsize,
    /// Unused: each message now carries its own encoded frame, so there is
    /// no shared cache to size. Kept so existing configuration compiles.
    pub encoded_delivery_capacity: NonZeroUsize,
    pub delivery_batch_size: NonZeroUsize,
    pub connection_limits: ConnectionLimits,
    pub request_timeouts: RequestTimeouts,
    pub message_limits: MessageLimits,
    pub limits: RelayLimits,
    pub topics: Vec<TopicConfig>,
}

impl Default for QuicServerConfig {
    /// The capacities the server binary uses when none are given, with no
    /// authentication and no startup topics. Starting from this and
    /// overriding what matters keeps callers unaffected by new settings.
    fn default() -> Self {
        let capacity = |value| NonZeroUsize::new(value).expect("default capacities are positive");
        Self {
            authentication: None,
            command_capacity: capacity(DEFAULT_QUEUE_CAPACITY),
            client_mailbox_capacity: capacity(DEFAULT_QUEUE_CAPACITY),
            max_connections: capacity(DEFAULT_MAX_CONNECTIONS),
            encoded_delivery_capacity: capacity(DEFAULT_MAX_CONNECTIONS),
            delivery_batch_size: capacity(DEFAULT_DELIVERY_BATCH_SIZE),
            connection_limits: ConnectionLimits::default(),
            request_timeouts: RequestTimeouts::default(),
            message_limits: MessageLimits::default(),
            limits: RelayLimits::default(),
            topics: Vec::new(),
        }
    }
}

pub struct TopicConfig {
    pub topic_id: TopicId,
    pub max_pending_messages: NonZeroUsize,
}

impl QuicServerConfig {
    pub(super) fn communication_config(&self) -> ServerCommunicationConfig {
        ServerCommunicationConfig {
            message_limits: self.message_limits,
            connection_limits: self.connection_limits,
            request_timeouts: self.request_timeouts,
        }
    }

    pub(super) fn service_mailbox_capacity(&self) -> usize {
        self.limits
            .service_mailbox_capacity
            .unwrap_or(self.client_mailbox_capacity)
            .get()
    }

    pub(super) fn create_broker(&self) -> Broker {
        let mut broker = Broker::with_settings(BrokerSettings {
            first_reserved_topic: Some(TopicId(communication::TopicId::FIRST_RESERVED.0)),
            direct_topic: Some(TopicId(communication::TopicId::DIRECT.0)),
            // The presence topic is the relay's own and does not count.
            max_topics: self.limits.max_topics.get().saturating_add(1),
            ..BrokerSettings::default()
        });
        broker.enable_presence(
            TopicId(communication::TopicId::PRESENCE.0),
            Box::new(WirePresenceEncoder),
        );
        for topic in &self.topics {
            broker.register_topic(topic.topic_id, topic.max_pending_messages.get());
        }
        broker
    }
}
