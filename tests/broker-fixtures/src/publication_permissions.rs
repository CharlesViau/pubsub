use super::broker::{BrokerBuilder, a_broker};
use super::client::{a_client_id, another_client_id};
use super::message_builder::a_message;
use super::topic::a_topic_id;
use ::broker::Broker;
use ::broker::commands::{RequestGrantPublication, RequestPublish, RequestRevokePublication};
use ::broker::{ClientId, ClientRole};

pub const SERVICE: ClientId = ClientId(10);

pub fn a_controlled_broker() -> BrokerBuilder {
    a_broker()
        .without_messages()
        .with_connected_client(another_client_id())
        .with_client_role(SERVICE, ClientRole::Service)
}

pub fn grant_player(broker: &mut Broker) {
    assert_eq!(
        broker.request_grant_publication(SERVICE, a_client_id(), a_topic_id()),
        Ok(true)
    );
}

pub fn publication() -> RequestPublish {
    RequestPublish {
        client_id: a_client_id(),
        message: a_message().build(),
    }
}

pub fn grant() -> RequestGrantPublication {
    RequestGrantPublication {
        requester_id: SERVICE,
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn revoke() -> RequestRevokePublication {
    RequestRevokePublication {
        requester_id: SERVICE,
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}
