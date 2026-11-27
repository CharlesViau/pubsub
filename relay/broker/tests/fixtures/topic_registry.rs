use super::client::a_client_id;
use super::message_builder::a_message;
use super::topic::{a_topic_id, capacity_for_two_messages};
use broker::domain::client::ClientId;
use broker::domain::message::Message;
use broker::domain::topic::TopicId;
use broker::domain::topic_registry::TopicRegistry;
use std::collections::HashMap;

pub fn an_empty_topic_registry() -> TopicRegistryBuilder {
    a_topic_registry().without_topics()
}

pub fn a_topic_registry() -> TopicRegistryBuilder {
    TopicRegistryBuilder::default()
}

pub struct TopicRegistryBuilder {
    topics: HashMap<TopicId, usize>,
    subscriptions: Vec<(ClientId, TopicId)>,
    messages: Vec<Message>,
}

impl Default for TopicRegistryBuilder {
    fn default() -> Self {
        Self {
            topics: HashMap::new(),
            subscriptions: Vec::new(),
            messages: Vec::new(),
        }
        .with_topic_capacity(a_topic_id(), capacity_for_two_messages())
        .with_subscription(a_client_id(), a_topic_id())
        .with_pending_message(a_message().build())
    }
}

impl TopicRegistryBuilder {
    pub fn with_topic_capacity(mut self, topic_id: TopicId, max_pending_messages: usize) -> Self {
        self.topics.insert(topic_id, max_pending_messages);
        self
    }

    pub fn with_subscription(mut self, client_id: ClientId, topic_id: TopicId) -> Self {
        self.topics
            .entry(topic_id)
            .or_insert_with(capacity_for_two_messages);
        self.subscriptions.push((client_id, topic_id));
        self
    }

    pub fn with_pending_message(mut self, message: Message) -> Self {
        self.topics
            .entry(message.topic_id())
            .or_insert_with(capacity_for_two_messages);
        self.messages = vec![message];
        self
    }

    pub fn without_messages(mut self) -> Self {
        self.messages.clear();
        self
    }

    pub fn without_subscriptions(mut self) -> Self {
        self.subscriptions.clear();
        self
    }

    pub fn without_topics(mut self) -> Self {
        self.topics.clear();
        self.subscriptions.clear();
        self.messages.clear();
        self
    }

    pub fn build(self) -> TopicRegistry {
        let mut registry = TopicRegistry::default();
        for (topic_id, capacity) in self.topics {
            registry.register_topic(topic_id, capacity);
        }
        for (client_id, topic_id) in self.subscriptions {
            registry
                .subscribe(client_id, topic_id)
                .expect("the fixture registered the topic");
        }
        for message in self.messages {
            registry.publish(message).expect("the fixture has capacity");
        }
        registry
    }
}

pub(crate) fn dispatch_recipients(
    registry: &mut TopicRegistry,
    topic_id: TopicId,
) -> Vec<ClientId> {
    registry
        .publish(a_message().with_topic_id(topic_id).build())
        .unwrap();
    registry
        .take_next_dispatch(topic_id)
        .unwrap()
        .unwrap()
        .recipient_ids
}
