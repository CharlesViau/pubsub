use crate::domain::client::ClientId;
use crate::domain::client_registry::ClientNotConnected;
use crate::domain::message::Message;
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::{PublishError, error::TopicLookupError};

#[derive(Debug, thiserror::Error)]
pub enum RequestPublishError {
    #[error("client {client_id:?} is not authorized to publish to this topic")]
    Unauthorized {
        client_id: ClientId,
        message: Message,
    },
    #[error("client {client_id:?} is not connected")]
    ClientNotConnected {
        client_id: ClientId,
        message: Message,
    },
    #[error(transparent)]
    Publish(#[from] PublishError),
}

impl RequestPublishError {
    pub(crate) fn from_permission_error(
        error: PublicationPermissionError,
        message: Message,
    ) -> Self {
        match error {
            PublicationPermissionError::Unauthorized(client_id) => {
                Self::Unauthorized { client_id, message }
            }
            PublicationPermissionError::ClientNotConnected(client_id) => {
                Self::ClientNotConnected { client_id, message }
            }
            PublicationPermissionError::TopicNotRegistered(_) => {
                Self::Publish(PublishError::TopicNotRegistered(message))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PublicationPermissionError {
    #[error("client {0:?} is not authorized to change publication permissions")]
    Unauthorized(ClientId),
    #[error("client {0:?} is not connected")]
    ClientNotConnected(ClientId),
    #[error("topic {0:?} is not registered")]
    TopicNotRegistered(TopicId),
}

impl From<TopicLookupError> for PublicationPermissionError {
    fn from(error: TopicLookupError) -> Self {
        match error {
            TopicLookupError::TopicNotRegistered(topic_id) => Self::TopicNotRegistered(topic_id),
        }
    }
}

impl From<ClientNotConnected> for PublicationPermissionError {
    fn from(ClientNotConnected(client_id): ClientNotConnected) -> Self {
        Self::ClientNotConnected(client_id)
    }
}
