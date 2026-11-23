mod error;
mod validation;

use super::RequestTimeouts;
use authentication::AuthenticationGateway;
use broker::{Broker, TopicId};
use communication::MessageLimits;
pub use communication::quic::ConnectionLimits;
use communication::quic::ServerCommunicationConfig;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub use error::QuicServerConfigError;

pub const DEFAULT_DELIVERY_BATCH_SIZE: usize = 16;

#[cfg(test)]
#[path = "../../tests/quic_config.rs"]
mod tests;

pub struct QuicServerConfig {
    pub authentication: Option<Arc<dyn AuthenticationGateway>>,
    pub command_capacity: NonZeroUsize,
    pub client_mailbox_capacity: NonZeroUsize,
    pub max_connections: NonZeroUsize,
    pub encoded_delivery_capacity: NonZeroUsize,
    pub delivery_batch_size: NonZeroUsize,
    pub connection_limits: ConnectionLimits,
    pub request_timeouts: RequestTimeouts,
    pub message_limits: MessageLimits,
    pub topics: Vec<TopicConfig>,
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

    pub(super) fn create_broker(&self) -> Broker {
        let mut broker = Broker::default();
        for topic in &self.topics {
            broker.register_topic(topic.topic_id, topic.max_pending_messages.get());
        }
        broker
    }
}
