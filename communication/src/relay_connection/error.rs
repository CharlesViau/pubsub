mod conversion;
mod publication;

pub use publication::SendPublicationError;

use crate::MessageError;
use crate::{
    AuthenticationRejection, DisconnectRejection, MessageEncodeError,
    PublicationPermissionRejection, PublishRejection, SubscriptionRejection, TopicRejection, quic,
};

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("connection authentication failed: {0}")]
    Authentication(#[source] RequestError),
    #[error("binding the client socket failed: {0}")]
    Bind(#[from] std::io::Error),
    #[error("starting the QUIC connection failed: {0}")]
    Connect(#[from] quic::ConnectError),
    #[error("establishing the QUIC connection failed: {0}")]
    Connection(#[from] quic::ConnectionError),
    #[error("connecting to the server timed out")]
    TimedOut,
}

#[derive(Debug, thiserror::Error)]
pub enum RequestError {
    #[error("the authenticated session expired; reconnect with a valid access token")]
    AuthenticationExpired,
    #[error("the server rejected authentication: {0:?}")]
    AuthenticationRejected(AuthenticationRejection),
    #[error("reliable deliveries were lost; resynchronization is required")]
    ResynchronizationRequired,
    #[error("a service disconnected this client; do not reconnect automatically")]
    DisconnectedByService,
    #[error("encoding the request failed: {0}")]
    Encode(#[from] MessageEncodeError),
    #[error("writing the request failed: {0}")]
    Write(#[source] quic::WriteError),
    #[error("reading the response failed: {0}")]
    Read(#[source] quic::ReadFrameError),
    #[error("the QUIC connection closed: {0}")]
    Connection(#[source] quic::ConnectionError),
    #[error("the response violates the protocol: {0}")]
    Protocol(#[from] MessageError),
    #[error("the response stream ended before the server replied")]
    Closed,
    #[error("the request timed out")]
    TimedOut,
    #[error("all request identifiers have been used")]
    RequestIdsExhausted,
    #[error("the server rejected the publication: {0:?}")]
    PublishRejected(PublishRejection),
    #[error("the server rejected the publication permission operation: {0:?}")]
    PublicationPermissionRejected(PublicationPermissionRejection),
    #[error("the server rejected the subscription operation: {0:?}")]
    SubscriptionRejected(SubscriptionRejection),
    #[error("the server rejected the topic operation: {0:?}")]
    TopicRejected(TopicRejection),
    #[error("the server refused to disconnect the client: {0:?}")]
    DisconnectRejected(DisconnectRejection),
}

#[derive(Debug, thiserror::Error)]
pub enum ReceiveError {
    #[error("the authenticated session expired; reconnect with a valid access token")]
    AuthenticationExpired,
    #[error("reliable deliveries were lost; resynchronization is required")]
    ResynchronizationRequired,
    #[error("a service disconnected this client; do not reconnect automatically")]
    DisconnectedByService,
    #[error("the QUIC connection closed: {0}")]
    Connection(#[source] quic::ConnectionError),
    #[error("reading the delivery failed: {0}")]
    Read(#[source] quic::ReadFrameError),
    #[error("the delivery violates the protocol: {0}")]
    Protocol(#[from] MessageError),
    #[error("the delivery stream ended")]
    Closed,
}

#[derive(Debug, thiserror::Error)]
pub enum CloseError {
    #[error("waiting for the client connection to close timed out")]
    TimedOut,
}
