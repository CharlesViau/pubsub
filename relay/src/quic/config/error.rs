use broker::TopicId;
use communication::quic::{ConfigureServerError, ServerCommunicationConfigError};

use crate::QuicServerError;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum QuicServerConfigError {
    #[error("the command capacity is {configured}, but the channel supports at most {maximum}")]
    CommandCapacityTooLarge { configured: usize, maximum: usize },
    #[error("topic {0:?} is configured more than once")]
    DuplicateTopic(TopicId),
    #[error(
        "the frame limit is {configured} bytes, but control frames and minimum publications require {minimum}"
    )]
    FrameLimitTooSmall { configured: usize, minimum: usize },
    #[error(
        "the receive window is {configured} bytes, but must fit the {minimum}-byte frame limit"
    )]
    ReceiveWindowTooSmall { configured: usize, minimum: usize },
    #[error("the send window is {configured} bytes, but must fit the {minimum}-byte frame limit")]
    SendWindowTooSmall { configured: usize, minimum: usize },
    #[error("the receive window of {0} bytes exceeds QUIC's representable limit")]
    ReceiveWindowTooLarge(usize),
    #[error("the first request timeout must be positive and representable as a deadline")]
    InvalidFirstRequestTimeout,
    #[error("the frame completion timeout must be positive and representable as a deadline")]
    InvalidFrameCompletionTimeout,
}

impl From<ServerCommunicationConfigError> for QuicServerConfigError {
    fn from(error: ServerCommunicationConfigError) -> Self {
        match error {
            ServerCommunicationConfigError::FrameLimitTooSmall {
                configured,
                minimum,
            } => Self::FrameLimitTooSmall {
                configured,
                minimum,
            },
            ServerCommunicationConfigError::ReceiveWindowTooSmall {
                configured,
                minimum,
            } => Self::ReceiveWindowTooSmall {
                configured,
                minimum,
            },
            ServerCommunicationConfigError::SendWindowTooSmall {
                configured,
                minimum,
            } => Self::SendWindowTooSmall {
                configured,
                minimum,
            },
            ServerCommunicationConfigError::ReceiveWindowTooLarge(window) => {
                Self::ReceiveWindowTooLarge(window)
            }
            ServerCommunicationConfigError::InvalidFirstRequestTimeout => {
                Self::InvalidFirstRequestTimeout
            }
            ServerCommunicationConfigError::InvalidFrameCompletionTimeout => {
                Self::InvalidFrameCompletionTimeout
            }
        }
    }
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
