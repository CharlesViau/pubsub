use pubsub::domain::broker::Broker;
use pubsub::domain::client::ClientId;
use pubsub::domain::message::Message;
use pubsub::domain::topic::TopicId;

pub fn an_empty_broker() -> Broker {
    Broker::default()
}

pub fn a_broker() -> BrokerBuilder {
    BrokerBuilder::default()
}

#[derive(Default)]
pub struct BrokerBuilder {
    broker: Broker,
}

impl BrokerBuilder {
    pub fn with_subscription(mut self, client_id: ClientId, topic_id: TopicId) -> Self {
        self.broker.register_topic(topic_id);
        self.broker
            .subscribe(client_id, topic_id)
            .expect("the fixture registered the topic");

        self
    }

    pub fn with_pending_message(mut self, message: Message) -> Self {
        self.broker.register_topic(message.topic_id);
        self.broker
            .publish(message)
            .expect("the fixture registered the topic");

        self
    }

    pub fn build(self) -> Broker {
        self.broker
    }
}
