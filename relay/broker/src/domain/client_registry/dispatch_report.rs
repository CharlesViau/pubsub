use crate::domain::client::ClientId;
use crate::domain::client_registry::QueueMessageError;
use crate::domain::message::{Message, Reliability};
use std::sync::Arc;

#[derive(Debug)]
pub struct DispatchReport {
    pub message: Arc<Message>,
    pub queued_client_ids: Vec<ClientId>,
    pub full_client_ids: Vec<ClientId>,
    pub disconnected_client_ids: Vec<ClientId>,
}

impl DispatchReport {
    pub fn clients_requiring_resynchronization(&self) -> &[ClientId] {
        match self.message.reliability() {
            Reliability::Reliable => &self.full_client_ids,
            Reliability::Unreliable => &[],
        }
    }

    pub(super) fn new(message: Message) -> Self {
        Self {
            message: Arc::new(message),
            queued_client_ids: Vec::new(),
            full_client_ids: Vec::new(),
            disconnected_client_ids: Vec::new(),
        }
    }

    pub(super) fn record_queue_result(
        &mut self,
        client_id: ClientId,
        result: Result<(), QueueMessageError>,
    ) {
        match result {
            Ok(()) => self.queued_client_ids.push(client_id),
            Err(QueueMessageError::MailboxFull(client_id)) => {
                self.full_client_ids.push(client_id);
            }
            Err(QueueMessageError::ClientNotConnected(client_id)) => {
                self.disconnected_client_ids.push(client_id);
            }
        }
    }
}
