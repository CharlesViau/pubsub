use super::super::{ConnectionError, ReadFrameError, WriteError};
use crate::{
    AuthenticationRejection, DisconnectRejection, MessageEncodeError, MessageError,
    PublicationPermissionRejection, PublishRejection, SubscriptionRejection, TopicRejection,
};

#[derive(Debug, thiserror::Error)]
pub enum RequestExchangeError {
    #[error("the QUIC connection closed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("encoding the request failed: {0}")]
    Encode(#[from] MessageEncodeError),
    #[error("writing the request failed: {0}")]
    Write(#[from] WriteError),
    #[error("reading the response failed: {0}")]
    Read(#[from] ReadFrameError),
    #[error("the response violates the protocol: {0}")]
    Protocol(#[from] MessageError),
    #[error("the response stream ended before the peer replied")]
    Closed,
    #[error("the request timed out")]
    TimedOut,
    #[error("all request identifiers have been used")]
    RequestIdsExhausted,
    #[error("the peer rejected authentication: {0:?}")]
    AuthenticationRejected(AuthenticationRejection),
    #[error("the peer rejected the publication: {0:?}")]
    PublishRejected(PublishRejection),
    #[error("the peer rejected the subscription operation: {0:?}")]
    SubscriptionRejected(SubscriptionRejection),
    #[error("the peer rejected the publication permission operation: {0:?}")]
    PublicationPermissionRejected(PublicationPermissionRejection),
    #[error("the peer rejected the topic operation: {0:?}")]
    TopicRejected(TopicRejection),
    #[error("the peer refused to disconnect the client: {0:?}")]
    DisconnectRejected(DisconnectRejection),
}
