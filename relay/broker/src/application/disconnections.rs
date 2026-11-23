use crate::domain::client::ClientId;
use crate::domain::client_disconnection_error::ClientDisconnectionError;
use std::future::Future;

pub type ClientDisconnectionResult = Result<(), ClientDisconnectionError>;

/// Disconnects a player on behalf of a requesting service.
pub trait ClientDisconnector: Send + Sync {
    fn disconnect_client(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
    ) -> impl Future<Output = Result<ClientDisconnectionResult, DisconnectionSubmissionError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DisconnectionSubmissionError {
    #[error("broker command queue is full")]
    CommandQueueFull,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("the disconnection outcome is unknown")]
    OutcomeUnknown,
}
