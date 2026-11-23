use crate::domain::message::Message;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum QueueDeliveryError {
    #[error("client is not connected")]
    ClientNotConnected(Arc<Message>),
    #[error("client mailbox is full")]
    MailboxFull(Arc<Message>),
}

impl QueueDeliveryError {
    pub fn into_message(self) -> Arc<Message> {
        match self {
            Self::ClientNotConnected(message) | Self::MailboxFull(message) => message,
        }
    }
}
