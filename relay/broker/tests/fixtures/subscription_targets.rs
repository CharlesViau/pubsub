use super::broker::{BrokerBuilder, a_broker};
use super::client::{a_client_id, another_client_id};
use super::message_builder::a_message;
use super::topic::a_topic_id;
use broker::Broker;
use broker::commands::{RequestSubscribeClient, RequestUnsubscribeClient};
use broker::domain::client::{ClientId, ClientRole};
use broker::domain::client_registry::DispatchReport;

pub const SERVICE: ClientId = ClientId(10);

pub fn unknown_client_id() -> ClientId {
    ClientId(99)
}

pub fn a_subscription_broker() -> BrokerBuilder {
    a_broker()
        .without_messages()
        .without_subscriptions()
        .with_connected_client(another_client_id())
        .with_client_role(SERVICE, ClientRole::Service)
}

pub fn subscribe_client() -> RequestSubscribeClient {
    RequestSubscribeClient {
        requester_id: SERVICE,
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn unsubscribe_client() -> RequestUnsubscribeClient {
    RequestUnsubscribeClient {
        requester_id: SERVICE,
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn dispatch_publication(broker: &mut Broker) -> DispatchReport {
    broker.publish(a_message().build()).unwrap();
    broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap()
}
