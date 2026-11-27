use broker::TopicId;
use communication::quic::{ConfigureServerError, ServerCommunicationConfigError};

use crate::QuicServerError;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum QuicServerConfigError {
    #[error("the command capacity is {configured}, but the channel supports at most {maximum}")]
    CommandCapacityTooLarge { configured: usize, maximum: usize },
    #[error("the pending connection capacity is {configured}, but supports at most {maximum}")]
    PendingConnectionCapacityTooLarge { configured: usize, maximum: usize },
    #[error("topic {0:?} is configured more than once")]
    DuplicateTopic(TopicId),
    #[error("topic {0:?} is reserved for the relay")]
    ReservedTopic(TopicId),
    #[error("{configured} topics are configured, but the topic limit is {maximum}")]
    TooManyTopics { configured: usize, maximum: usize },
    #[error("{configured} reliable lanes are configured, but clients accept at most {maximum}")]
    TooManyReliableLanes { configured: usize, maximum: usize },
    /// What the connections themselves refuse: frame limit, windows,
    /// liveness and request deadlines.
    #[error(transparent)]
    Communication(#[from] ServerCommunicationConfigError),
}

impl From<ConfigureServerError> for QuicServerError {
    fn from(error: ConfigureServerError) -> Self {
        match error {
            ConfigureServerError::Configuration(error) => Self::Configuration(error.into()),
            ConfigureServerError::SharedTransportConfiguration => {
                Self::SharedTransportConfiguration
            }
        }
    }
}
