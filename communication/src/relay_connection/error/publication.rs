use crate::MessageEncodeError;
use crate::quic::{CloseReason, ConnectionError, SendDatagramError};

#[derive(Debug, thiserror::Error)]
pub enum SendPublicationError {
    #[error("encoding the publication failed: {0}")]
    Encode(#[from] MessageEncodeError),
    #[error("the publication exceeds the connection's datagram size limit")]
    TooLarge,
    #[error("the peer does not support publication datagrams")]
    UnsupportedByPeer,
    #[error("datagrams are disabled locally")]
    Disabled,
    #[error("the authenticated session expired; reconnect with a valid access token")]
    AuthenticationExpired,
    #[error("reliable deliveries were lost; resynchronization is required")]
    ResynchronizationRequired,
    #[error("a service disconnected this client; do not reconnect automatically")]
    DisconnectedByService,
    #[error("the QUIC connection closed: {0}")]
    Connection(#[source] ConnectionError),
}

impl From<SendDatagramError> for SendPublicationError {
    fn from(error: SendDatagramError) -> Self {
        match error {
            SendDatagramError::UnsupportedByPeer => Self::UnsupportedByPeer,
            SendDatagramError::Disabled => Self::Disabled,
            SendDatagramError::TooLarge => Self::TooLarge,
            SendDatagramError::ConnectionLost(source) => source.into(),
        }
    }
}

impl From<ConnectionError> for SendPublicationError {
    fn from(error: ConnectionError) -> Self {
        match CloseReason::from_connection_error(&error) {
            Some(CloseReason::AuthenticationExpired) => Self::AuthenticationExpired,
            Some(CloseReason::ResynchronizationRequired) => Self::ResynchronizationRequired,
            Some(CloseReason::DisconnectedByService) => Self::DisconnectedByService,
            None => Self::Connection(error),
        }
    }
}
