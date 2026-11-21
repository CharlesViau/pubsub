use std::sync::Arc;

use crate::domain::client::ClientId;
use crate::domain::client_registry::{ClientNotConnected, ClientRegistry, DispatchReport};
use crate::domain::message::Message;
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::TopicRegistry;
use crate::domain::topic_registry::error::{PublishError, TopicLookupError};

#[derive(Default)]
pub struct Broker {
    topics: TopicRegistry,
    clients: ClientRegistry,
}

impl Broker {
    pub fn register_topic(&mut self, topic_id: TopicId, max_pending_messages: usize) {
        self.topics.register_topic(topic_id, max_pending_messages);
    }

    pub fn connect(&mut self, client_id: ClientId, max_pending_messages: usize) {
        self.clients
            .on_client_connected(client_id, max_pending_messages);
    }

    pub fn disconnect(&mut self, client_id: ClientId) {
        let Some(client) = self.clients.on_client_disconnected(client_id) else {
            return;
        };
        self.topics
            .unsubscribe_from_topics(client.id(), client.subscribed_topic_ids());
    }

    pub fn publish(&mut self, message: Message) -> Result<(), PublishError> {
        self.topics.publish(message)
    }

    pub fn subscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicLookupError> {
        let added = self.topics.subscribe(client_id, topic_id)?;
        if added {
            self.clients.add_subscription(client_id, topic_id);
        }
        Ok(added)
    }

    pub fn unsubscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicLookupError> {
        let removed = self.topics.unsubscribe(client_id, topic_id)?;
        if removed {
            self.clients.remove_subscription(client_id, topic_id);
        }
        Ok(removed)
    }

    pub fn dispatch_next_topic_message(
        &mut self,
        topic_id: TopicId,
    ) -> Result<Option<DispatchReport>, TopicLookupError> {
        let Some(dispatch) = self.topics.take_next_dispatch(topic_id)? else {
            return Ok(None);
        };

        Ok(Some(self.clients.queue_for_connected_recipients(dispatch)))
    }

    pub fn take_next_message_for_client(
        &mut self,
        client_id: ClientId,
    ) -> Result<Option<Arc<Message>>, ClientNotConnected> {
        self.clients.take_next_message_for_client(client_id)
    }
}
