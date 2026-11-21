use super::message_builder::a_message;
use super::topic::{a_topic_id, capacity_for_two_messages};
use broker::domain::client::{Client, ClientId};
use broker::domain::message::Message;
use broker::domain::topic::TopicId;
use std::collections::HashSet;
use std::sync::Arc;

pub fn a_client_id() -> ClientId {
    ClientId(1)
}

pub fn another_client_id() -> ClientId {
    ClientId(2)
}

pub fn a_client() -> ClientBuilder {
    ClientBuilder::default()
}

pub struct ClientBuilder {
    messages: Vec<Arc<Message>>,
    subscriptions: HashSet<TopicId>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            messages: vec![a_message().build().into()],
            subscriptions: HashSet::from([a_topic_id()]),
        }
    }
}

impl ClientBuilder {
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
        let mut client = Client::new(a_client_id(), capacity_for_two_messages());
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
