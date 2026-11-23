use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::error::TopicLookupError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SubscriptionError {
    #[error("client {0:?} is not authorized to change subscriptions")]
    Unauthorized(ClientId),
    #[error("client {0:?} is not connected")]
    ClientNotConnected(ClientId),
    #[error("topic {0:?} is not registered")]
    TopicNotRegistered(TopicId),
}

impl From<TopicLookupError> for SubscriptionError {
    fn from(error: TopicLookupError) -> Self {
        match error {
            TopicLookupError::TopicNotRegistered(topic_id) => Self::TopicNotRegistered(topic_id),
        }
    }
}
