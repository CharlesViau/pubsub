use ::broker::TopicId;
use ::broker::{Message, Reliability};

use super::payload::a_payload;
use super::topic::a_topic_id;

pub fn a_message() -> MessageBuilder {
    MessageBuilder::default()
}

pub struct MessageBuilder {
    topic_id: TopicId,
    reliability: Reliability,
    payload: Vec<u8>,
}

impl Default for MessageBuilder {
    fn default() -> Self {
        Self {
            topic_id: a_topic_id(),
            reliability: Reliability::Reliable,
            payload: a_payload().to_vec(),
        }
    }
}

impl MessageBuilder {
    pub fn with_topic_id(mut self, topic_id: TopicId) -> Self {
        self.topic_id = topic_id;
        self
    }

    pub fn with_payload(mut self, payload: &[u8]) -> Self {
        self.payload = payload.to_vec();
        self
    }

    pub fn with_reliability(mut self, reliability: Reliability) -> Self {
        self.reliability = reliability;
        self
    }

    pub fn build(self) -> Message {
        Message {
            sender: None,
            wire_frame: Default::default(),
            topic_id: self.topic_id,
            reliability: self.reliability,
            payload: self.payload,
        }
    }
}
