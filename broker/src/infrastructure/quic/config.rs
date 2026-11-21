use crate::Broker;
use crate::domain::topic::TopicId;
use protocol::FrameCodec;
use std::num::NonZeroUsize;

pub struct QuicServerConfig {
    pub command_capacity: NonZeroUsize,
    pub client_mailbox_capacity: NonZeroUsize,
    pub max_connections: NonZeroUsize,
    pub encoded_delivery_capacity: NonZeroUsize,
    pub codec: FrameCodec,
    pub topics: Vec<TopicConfig>,
}

pub struct TopicConfig {
    pub topic_id: TopicId,
    pub max_pending_messages: NonZeroUsize,
}

impl QuicServerConfig {
    pub(super) fn create_broker(&self) -> Broker {
        let mut broker = Broker::default();
        for topic in &self.topics {
            broker.register_topic(topic.topic_id, topic.max_pending_messages.get());
        }
        broker
    }
}
