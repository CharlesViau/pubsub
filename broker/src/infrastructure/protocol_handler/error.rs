use crate::application::publisher::PublishSubmissionError;
use crate::application::subscriptions::SubscriptionSubmissionError;
use protocol::{DecodeError, EncodeError};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HandleRequestError {
    #[error("invalid request frame: {0}")]
    Decode(#[from] DecodeError),
    #[error("the packet is not supported by this request handler")]
    UnexpectedPacket,
    #[error("broker command queue is full")]
    CommandQueueFull,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("broker reply was lost; the request outcome is unknown")]
    ReplyLost,
    #[error("cannot encode the response to {consumed} consumed bytes: {source}")]
    EncodeResponse {
        consumed: usize,
        #[source]
        source: EncodeError,
    },
}

impl From<PublishSubmissionError> for HandleRequestError {
    fn from(error: PublishSubmissionError) -> Self {
        match error {
            PublishSubmissionError::CommandQueueFull => Self::CommandQueueFull,
            PublishSubmissionError::BrokerClosed => Self::BrokerClosed,
            PublishSubmissionError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}

impl From<SubscriptionSubmissionError> for HandleRequestError {
    fn from(error: SubscriptionSubmissionError) -> Self {
        match error {
            SubscriptionSubmissionError::CommandQueueFull => Self::CommandQueueFull,
            SubscriptionSubmissionError::BrokerClosed => Self::BrokerClosed,
            SubscriptionSubmissionError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}
