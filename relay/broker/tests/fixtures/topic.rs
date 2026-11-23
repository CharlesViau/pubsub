use super::client::a_client_id;
use super::message_builder::a_message;
use ::broker::domain::client::ClientId;
use ::broker::domain::message::Message;
use ::broker::domain::topic::Topic;

pub fn a_topic() -> TopicBuilder {
    TopicBuilder::default()
}

pub struct TopicBuilder {
    capacity: usize,
    messages: Vec<Message>,
    subscribers: Vec<ClientId>,
}

impl Default for TopicBuilder {
    fn default() -> Self {
        Self {
            capacity: capacity_for_two_messages(),
            messages: Vec::new(),
            subscribers: Vec::new(),
        }
        .with_message(a_message().build())
        .with_subscriber(a_client_id())
    }
}

impl TopicBuilder {
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    pub fn with_message(mut self, message: Message) -> Self {
        self.messages = vec![message];
        self
    }

    pub fn with_messages(mut self, messages: impl IntoIterator<Item = Message>) -> Self {
        self.messages = messages.into_iter().collect();
        self
    }

    pub fn without_messages(mut self) -> Self {
        self.messages.clear();
        self
    }

    pub fn with_subscriber(mut self, client_id: ClientId) -> Self {
        self.subscribers = vec![client_id];
        self
    }

    pub fn with_subscribers(mut self, subscribers: impl IntoIterator<Item = ClientId>) -> Self {
        self.subscribers = subscribers.into_iter().collect();
        self
    }

    pub fn without_subscribers(mut self) -> Self {
        self.subscribers.clear();
        self
    }

    pub fn build(self) -> Topic {
        let mut topic = Topic::new(self.capacity);
        for message in self.messages {
            topic.enqueue(message).expect("the fixture has capacity");
        }
        for client_id in self.subscribers {
            topic.add_subscriber(client_id);
        }
        topic
    }
}

#[path = "../../../../tests/broker-fixtures/src/topic.rs"]
mod values;
pub use values::*;
