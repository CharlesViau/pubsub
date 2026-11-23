use super::{ClientConnection, ClientDisconnectReason, ClientId};
use crate::domain::message::Message;
use std::fmt;
use std::sync::Arc;

#[derive(Debug)]
pub struct DeliveryBatch {
    pub(super) messages: Vec<Arc<Message>>,
    pub(super) receipt: DeliveryReceipt,
}

impl DeliveryBatch {
    pub fn into_parts(self) -> (Vec<Arc<Message>>, DeliveryReceipt) {
        (self.messages, self.receipt)
    }
}

pub struct DeliveryReceipt {
    pub(super) mailbox_identity: Arc<()>,
    pub(super) reserved_messages: usize,
    pub(super) connection: Option<Arc<dyn ClientConnection>>,
}

impl fmt::Debug for DeliveryReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeliveryReceipt")
            .field("reserved_messages", &self.reserved_messages)
            .finish_non_exhaustive()
    }
}

impl Drop for DeliveryReceipt {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take()
            && connection.is_open()
        {
            connection.close(ClientDisconnectReason::ResynchronizationRequired);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("delivery completion does not match the active mailbox batch")]
pub struct InvalidDeliveryReceipt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DeliveryBatchError {
    #[error("client {0:?} is not connected")]
    ClientNotConnected(ClientId),
    #[error(transparent)]
    InvalidReceipt(#[from] InvalidDeliveryReceipt),
}
