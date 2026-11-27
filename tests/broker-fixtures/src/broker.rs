use super::client::{a_client_id, another_client_id};
use super::client_connection::an_open_connection;
use super::message_builder::a_message;
use super::payload::another_payload;
use super::topic::{
    a_topic_id, another_topic_id, capacity_for_one_message, capacity_for_two_messages,
};
use ::broker::Broker;
use ::broker::ClientNotConnected;
use ::broker::TopicId;
use ::broker::{ClientId, ClientRole};
use ::broker::{Message, Reliability};
use std::collections::{HashMap, HashSet};

pub fn an_empty_broker() -> BrokerBuilder {
    BrokerBuilder {
        topics: HashMap::new(),
        clients: HashMap::new(),
        subscriptions: HashSet::new(),
        dispatched_messages: Vec::new(),
        pending_messages: Vec::new(),
    }
}

pub fn a_broker() -> BrokerBuilder {
    BrokerBuilder::default()
}

pub fn a_service_broker() -> BrokerBuilder {
    a_broker().with_client_role(a_client_id(), ClientRole::Service)
}

pub fn a_broker_with_two_subscribers() -> BrokerBuilder {
    a_broker()
        .with_connected_client(another_client_id())
        .with_subscription(another_client_id(), a_topic_id())
}

pub fn a_broker_with_two_subscribers_on_two_topics() -> BrokerBuilder {
    a_broker_with_two_subscribers()
        .with_subscription(a_client_id(), another_topic_id())
        .with_subscription(another_client_id(), another_topic_id())
}

pub fn a_broker_with_a_full_mailbox() -> BrokerBuilder {
    a_broker_with_two_subscribers().with_client_capacity(a_client_id(), capacity_for_one_message())
}

pub fn a_broker_with_an_unreliable_overflow() -> BrokerBuilder {
    a_broker_with_a_full_mailbox().with_pending_message(
        a_message()
            .with_payload(another_payload())
            .with_reliability(Reliability::Unreliable)
            .build(),
    )
}

pub fn take_delivery_payloads(
    broker: &mut Broker,
    client_id: ClientId,
    reads: usize,
) -> Result<Vec<Option<Vec<u8>>>, ClientNotConnected> {
    (0..reads)
        .map(|_| {
            broker
                .take_next_message_for_client(client_id)
                .map(|message| message.map(|message| message.payload().to_vec()))
        })
        .collect()
}

pub struct BrokerBuilder {
    topics: HashMap<TopicId, usize>,
    clients: HashMap<ClientId, ClientFixture>,
    subscriptions: HashSet<(ClientId, TopicId)>,
    dispatched_messages: Vec<Message>,
    pending_messages: Vec<Message>,
}

struct ClientFixture {
    role: ClientRole,
    capacity: usize,
}

impl Default for ClientFixture {
    fn default() -> Self {
        Self {
            role: ClientRole::Player,
            capacity: capacity_for_two_messages(),
        }
    }
}

impl Default for BrokerBuilder {
    fn default() -> Self {
        an_empty_broker()
            .with_topic_capacity(a_topic_id(), capacity_for_two_messages())
            .with_connected_client(a_client_id())
            .with_subscription(a_client_id(), a_topic_id())
            .with_dispatched_message(a_message().build())
            .with_pending_message(a_message().with_payload(another_payload()).build())
    }
}

impl BrokerBuilder {
    pub fn with_topic_capacity(mut self, topic_id: TopicId, max_pending_messages: usize) -> Self {
        self.topics.insert(topic_id, max_pending_messages);
        self
    }

    pub fn with_connected_client(mut self, client_id: ClientId) -> Self {
        self.clients.entry(client_id).or_default();
        self
    }

    pub fn with_client_role(mut self, client_id: ClientId, role: ClientRole) -> Self {
        self.clients.entry(client_id).or_default().role = role;
        self
    }

    pub fn with_client_capacity(
        mut self,
        client_id: ClientId,
        max_pending_messages: usize,
    ) -> Self {
        self.clients.entry(client_id).or_default().capacity = max_pending_messages;
        self
    }

    pub fn with_subscription(mut self, client_id: ClientId, topic_id: TopicId) -> Self {
        self.topics
            .entry(topic_id)
            .or_insert_with(capacity_for_two_messages);
        self.subscriptions.insert((client_id, topic_id));
        self
    }

    pub fn with_pending_message(self, message: Message) -> Self {
        self.with_pending_messages([message])
    }

    pub fn with_pending_messages(mut self, messages: impl IntoIterator<Item = Message>) -> Self {
        self.pending_messages = messages.into_iter().collect();
        for message in &self.pending_messages {
            self.topics
                .entry(message.topic_id())
                .or_insert_with(capacity_for_two_messages);
        }
        self
    }

    pub fn with_dispatched_message(mut self, message: Message) -> Self {
        self.topics
            .entry(message.topic_id())
            .or_insert_with(capacity_for_two_messages);
        self.dispatched_messages = vec![message];
        self
    }

    pub fn without_messages(self) -> Self {
        self.without_pending_messages()
            .without_dispatched_messages()
    }

    pub fn without_pending_messages(mut self) -> Self {
        self.pending_messages.clear();
        self
    }

    pub fn without_dispatched_messages(mut self) -> Self {
        self.dispatched_messages.clear();
        self
    }

    pub fn without_subscriptions(mut self) -> Self {
        self.subscriptions.clear();
        self
    }

    pub fn without_clients(mut self) -> Self {
        self.clients.clear();
        self
    }

    pub fn without_topics(mut self) -> Self {
        self.topics.clear();
        self.subscriptions.clear();
        self.dispatched_messages.clear();
        self.pending_messages.clear();
        self
    }

    pub fn build(self) -> Broker {
        let mut broker = Broker::default();
        for (topic_id, capacity) in self.topics {
            broker.register_topic(topic_id, capacity);
        }
        for (client_id, client) in self.clients {
            broker.connect_with_role(
                client_id,
                client.role,
                client.capacity,
                an_open_connection(),
            );
        }
        for (client_id, topic_id) in self.subscriptions {
            broker
                .subscribe(client_id, topic_id)
                .expect("the fixture registered the topic");
        }
        for message in self.dispatched_messages {
            let topic_id = message.topic_id();
            broker
                .publish(message)
                .expect("the fixture topic has capacity");
            broker
                .dispatch_next_topic_message(topic_id)
                .expect("the fixture registered the topic")
                .expect("the fixture published a message");
        }
        for message in self.pending_messages {
            broker
                .publish(message)
                .expect("the fixture topic has capacity");
        }
        broker
    }
}
