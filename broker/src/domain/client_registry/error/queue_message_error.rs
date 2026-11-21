use crate::domain::client::ClientId;
use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub enum QueueMessageError {
    ClientNotConnected(ClientId),
    MailboxFull(ClientId),
}

impl fmt::Display for QueueMessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClientNotConnected(client_id) => {
                write!(f, "client {} is not connected", client_id.0)
            }
            Self::MailboxFull(client_id) => {
                write!(f, "client {} mailbox is full", client_id.0)
            }
        }
    }
}

impl std::error::Error for QueueMessageError {}
