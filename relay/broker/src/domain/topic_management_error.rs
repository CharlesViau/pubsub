use crate::domain::client::ClientId;
use crate::domain::publication_errors::PublicationPermissionError;
use crate::domain::topic::TopicId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TopicManagementError {
    #[error("client {0:?} is not authorized to manage topics")]
    Unauthorized(ClientId),
    #[error("client {0:?} is not connected")]
    ClientNotConnected(ClientId),
    #[error("topic {0:?} is reserved")]
    Reserved(TopicId),
    #[error("the topic limit has been reached")]
    TopicLimitReached,
    #[error("topic {0:?} is not registered")]
    TopicNotRegistered(TopicId),
}

impl From<PublicationPermissionError> for TopicManagementError {
    fn from(error: PublicationPermissionError) -> Self {
        match error {
            PublicationPermissionError::Unauthorized(client_id) => Self::Unauthorized(client_id),
            PublicationPermissionError::ClientNotConnected(client_id) => {
                Self::ClientNotConnected(client_id)
            }
            PublicationPermissionError::TopicNotRegistered(topic_id) => {
                Self::TopicNotRegistered(topic_id)
            }
        }
    }
}
