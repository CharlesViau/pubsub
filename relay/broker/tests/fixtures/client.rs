use super::client_connection::an_open_connection;
use super::message_builder::a_message;
use super::topic::{a_topic_id, capacity_for_two_messages};
use ::broker::domain::client::Client;
use ::broker::domain::message::Message;
use ::broker::domain::topic::TopicId;
use std::collections::HashSet;
use std::sync::Arc;

#[path = "../../../../tests/broker-fixtures/src/client.rs"]
mod identifiers;
pub use identifiers::{a_client_id, another_client_id};

pub fn a_client() -> ClientBuilder {
    ClientBuilder::default()
}

pub struct ClientBuilder {
    capacity: usize,
    messages: Vec<Arc<Message>>,
    subscriptions: HashSet<TopicId>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            capacity: capacity_for_two_messages(),
            messages: vec![a_message().build().into()],
            subscriptions: HashSet::from([a_topic_id()]),
        }
    }
}

impl ClientBuilder {
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    pub fn with_message(mut self, message: Arc<Message>) -> Self {
        self.messages = vec![message];
        self
    }

    pub fn with_subscription(mut self, topic_id: TopicId) -> Self {
        self.subscriptions.insert(topic_id);
        self
    }

    pub fn without_subscriptions(mut self) -> Self {
        self.subscriptions.clear();
        self
    }

    pub fn without_messages(mut self) -> Self {
        self.messages.clear();
        self
    }

    pub fn build(self) -> Client {
        let mut client = Client::new(a_client_id(), self.capacity, an_open_connection());
        for topic_id in self.subscriptions {
            client.add_subscription(topic_id);
        }
        for message in self.messages {
            client
                .queue_for_delivery(message)
                .expect("the fixture has capacity");
        }
        client
    }
}
