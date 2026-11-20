mod error;

use crate::domain::client::{Client, ClientId};
pub use crate::domain::relay::error::ClientNotConnected;
use crate::domain::topic::Dispatch;
use crate::message::Message;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Default)]
pub struct Relay {
    clients: HashMap<ClientId, Client>,
}

impl Relay {
    pub fn on_client_connected(&mut self, client_id: ClientId) {
        self.clients
            .entry(client_id)
            .or_insert_with(|| Client::new(client_id));
    }
    pub fn queue_message_for_client(
        &mut self,
        client_id: ClientId,
        message: &Arc<Message>,
    ) -> Result<(), ClientNotConnected> {
        let client = self.get_connected_client_mut(client_id)?;

        client.queue_for_delivery(Arc::clone(message));
        Ok(())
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
            .ok_or(ClientNotConnected(client_id))
    }

    pub fn queue_for_connected_recipients(&mut self, dispatch: Dispatch) {
        let message = Arc::new(dispatch.message);

        for recipient_id in dispatch.recipient_ids {
            if let Some(client) = self.clients.get_mut(&recipient_id) {
                client.queue_for_delivery(Arc::clone(&message));
            }
        }
    }

    pub fn on_client_disconnected(&mut self, client_id: ClientId) {
        self.clients.remove(&client_id);
    }
}
