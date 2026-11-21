use crate::Broker;
use crate::domain::client::ClientId;
use crate::domain::client_registry::{ClientNotConnected, DispatchReport};
use crate::domain::message::Message;
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::error::{PublishError, TopicLookupError};
use std::sync::Arc;

pub trait BrokerCommand: Send + 'static {
    type Output: Send + 'static;

    fn execute(self, broker: &mut Broker) -> Self::Output;
}

#[derive(Debug)]
pub struct RegisterTopic {
    pub topic_id: TopicId,
    pub max_pending_messages: usize,
}

impl BrokerCommand for RegisterTopic {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.register_topic(self.topic_id, self.max_pending_messages);
    }
}

#[derive(Debug)]
pub struct Connect {
    pub client_id: ClientId,
    pub max_pending_messages: usize,
}

impl BrokerCommand for Connect {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.connect(self.client_id, self.max_pending_messages);
    }
}

#[derive(Debug)]
pub struct Disconnect {
    pub client_id: ClientId,
}

impl BrokerCommand for Disconnect {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.disconnect(self.client_id);
    }
}

#[derive(Debug)]
pub struct Publish {
    pub message: Message,
}

impl BrokerCommand for Publish {
    type Output = Result<Vec<DispatchReport>, PublishError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        let topic_id = self.message.topic_id;
        broker.publish(self.message)?;
        Ok(dispatch_pending_messages(broker, topic_id))
    }
}

fn dispatch_pending_messages(broker: &mut Broker, topic_id: TopicId) -> Vec<DispatchReport> {
    let mut reports = Vec::new();
    while let Some(report) = broker
        .dispatch_next_topic_message(topic_id)
        .expect("a successfully published topic remains registered")
    {
        reports.push(report);
    }
    reports
}

#[derive(Debug)]
pub struct Subscribe {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for Subscribe {
    type Output = Result<bool, TopicLookupError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.subscribe(self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct Unsubscribe {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for Unsubscribe {
    type Output = Result<bool, TopicLookupError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.unsubscribe(self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct DispatchNextTopicMessage {
    pub topic_id: TopicId,
}

impl BrokerCommand for DispatchNextTopicMessage {
    type Output = Result<Option<DispatchReport>, TopicLookupError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.dispatch_next_topic_message(self.topic_id)
    }
}

#[derive(Debug)]
pub struct TakeNextMessageForClient {
    pub client_id: ClientId,
}

impl BrokerCommand for TakeNextMessageForClient {
    type Output = Result<Option<Arc<Message>>, ClientNotConnected>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.take_next_message_for_client(self.client_id)
    }
}
