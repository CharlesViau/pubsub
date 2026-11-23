use ::relay::{QuicServerConfig, TopicConfig};
use broker::TopicId;
use communication::MessageLimits;
use std::num::{NonZeroU32, NonZeroUsize};

const ENCODED_DELIVERY_CAPACITY: usize = 1024;

pub(crate) struct Settings {
    pub workers: NonZeroUsize,
    pub topics: NonZeroU32,
    pub max_connections: NonZeroUsize,
    pub command_capacity: NonZeroUsize,
    pub mailbox_capacity: NonZeroUsize,
    pub delivery_batch_size: NonZeroUsize,
}

impl Settings {
    pub fn broker_config(&self) -> QuicServerConfig {
        QuicServerConfig {
            limits: Default::default(),
            authentication: None,
            delivery_batch_size: self.delivery_batch_size,
            connection_limits: Default::default(),
            request_timeouts: Default::default(),
            command_capacity: self.command_capacity,
            client_mailbox_capacity: self.mailbox_capacity,
            max_connections: self.max_connections,
            encoded_delivery_capacity: NonZeroUsize::new(ENCODED_DELIVERY_CAPACITY)
                .expect("the encoded delivery capacity is positive"),
            message_limits: MessageLimits::default(),
            topics: (1..=self.topics.get())
                .map(|id| TopicConfig {
                    topic_id: TopicId(id),
                    max_pending_messages: NonZeroUsize::MIN,
                })
                .collect(),
        }
    }
}
