use pubsub::domain::message::Message;
use pubsub::domain::topic::TopicId;

use super::topic::a_topic_id;

pub fn a_message() -> MessageBuilder {
    MessageBuilder::default()
}

pub struct MessageBuilder {
    topic_id: TopicId,
    payload: Vec<u8>,
}

impl Default for MessageBuilder {
    fn default() -> Self {
        Self {
            topic_id: a_topic_id(),
            payload: Vec::new(),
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

    pub fn build(self) -> Message {
        Message {
            topic_id: self.topic_id,
            payload: self.payload,
        }
    }
}
