use super::super::client::a_client_id;
use super::super::client_connection::an_open_connection;
use super::super::message_builder::a_message;
use super::super::topic::{a_topic_id, capacity_for_two_messages};
use ::broker::ClientRole;
use ::broker::commands::{
    Connect, Disconnect, DispatchNextTopicMessage, Publish, RegisterTopic, Subscribe,
    TakeNextMessageForClient, Unsubscribe,
};

pub fn register_topic(capacity: usize) -> RegisterTopic {
    RegisterTopic {
        topic_id: a_topic_id(),
        max_pending_messages: capacity,
    }
}

pub fn connect() -> Connect {
    Connect {
        client_id: a_client_id(),
        role: ClientRole::Player,
        max_pending_messages: capacity_for_two_messages(),
        connection: an_open_connection(),
    }
}

pub fn disconnect() -> Disconnect {
    Disconnect {
        client_id: a_client_id(),
    }
}

pub fn subscribe() -> Subscribe {
    Subscribe {
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn unsubscribe() -> Unsubscribe {
    Unsubscribe {
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn dispatch_next() -> DispatchNextTopicMessage {
    DispatchNextTopicMessage {
        topic_id: a_topic_id(),
    }
}

pub fn take_message() -> TakeNextMessageForClient {
    TakeNextMessageForClient {
        client_id: a_client_id(),
    }
}

pub fn publish(payload: &[u8]) -> Publish {
    Publish {
        message: a_message().with_payload(payload).build(),
    }
}
