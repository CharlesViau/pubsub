mod dispatch_report;
mod error;

use crate::domain::client::{Client, ClientId};
pub use crate::domain::client_registry::error::{ClientNotConnected, QueueMessageError};
use crate::domain::message::Message;
use crate::domain::topic::{Dispatch, TopicId};
pub use dispatch_report::DispatchReport;
use std::collections::HashMap;
use std::sync::Arc;

/// Owns clients and their pending, in-memory deliveries.
#[derive(Default)]
pub struct ClientRegistry {
    clients: HashMap<ClientId, Client>,
}

impl ClientRegistry {
    pub fn on_client_connected(&mut self, client_id: ClientId, max_pending_messages: usize) {
        self.clients
            .entry(client_id)
            .or_insert_with(|| Client::disconnected(client_id))
            .connect(max_pending_messages);
    }

    pub(crate) fn add_subscription(&mut self, client_id: ClientId, topic_id: TopicId) {
        self.clients
            .entry(client_id)
            .or_insert_with(|| Client::disconnected(client_id))
            .add_subscription(topic_id);
    }

    pub(crate) fn remove_subscription(&mut self, client_id: ClientId, topic_id: TopicId) {
        let client = self
            .clients
            .get_mut(&client_id)
            .expect("a subscribed client is registered");
        client.remove_subscription(topic_id);
        if client.can_be_forgotten() {
            self.clients.remove(&client_id);
        }
    }

    pub fn queue_message_for_client(
        &mut self,
        client_id: ClientId,
        message: &Arc<Message>,
    ) -> Result<(), QueueMessageError> {
        let client = self
            .get_connected_client_mut(client_id)
            .map_err(|_| QueueMessageError::ClientNotConnected(client_id))?;

        client
            .queue_for_delivery(Arc::clone(message))
            .map_err(|_| QueueMessageError::MailboxFull(client_id))
    }

    pub fn take_next_message_for_client(
        &mut self,
        client_id: ClientId,
    ) -> Result<Option<Arc<Message>>, ClientNotConnected> {
        let client = self.get_connected_client_mut(client_id)?;

        Ok(client.take_next_message_for_delivery())
    }

    fn get_connected_client_mut(
        &mut self,
        client_id: ClientId,
    ) -> Result<&mut Client, ClientNotConnected> {
        self.clients
            .get_mut(&client_id)
            .filter(|client| client.is_connected())
            .ok_or(ClientNotConnected(client_id))
    }

    pub fn queue_for_connected_recipients(&mut self, dispatch: Dispatch) -> DispatchReport {
        let mut report = DispatchReport::new(dispatch.message);

        for recipient_id in dispatch.recipient_ids {
            let result = self.queue_message_for_client(recipient_id, &report.message);
            report.record_queue_result(recipient_id, result);
        }

        report
    }

    pub fn on_client_disconnected(&mut self, client_id: ClientId) -> Option<Client> {
        self.clients.remove(&client_id)
    }
}
