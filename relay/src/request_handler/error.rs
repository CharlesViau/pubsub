use broker::{
    DisconnectionSubmissionError, PermissionSubmissionError, PublishSubmissionError,
    SubscriptionSubmissionError, TopicSubmissionError,
};
use communication::{MessageDecodeError, MessageEncodeError, RequestProcessingError};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HandleRequestError {
    #[error("invalid request frame: {0}")]
    Decode(#[from] MessageDecodeError),
    #[error("the message is not supported by this request handler")]
    UnexpectedRequest,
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
        source: MessageEncodeError,
    },
}

impl From<RequestProcessingError> for HandleRequestError {
    fn from(error: RequestProcessingError) -> Self {
        match error {
            RequestProcessingError::Decode(error) => Self::Decode(error),
            RequestProcessingError::UnexpectedRequest => Self::UnexpectedRequest,
            RequestProcessingError::EncodeResponse { consumed, source } => {
                Self::EncodeResponse { consumed, source }
            }
        }
    }
}

impl From<PublishSubmissionError> for HandleRequestError {
    fn from(error: PublishSubmissionError) -> Self {
        match error {
            PublishSubmissionError::CommandQueueFull(_) => Self::CommandQueueFull,
            PublishSubmissionError::BrokerClosed(_) => Self::BrokerClosed,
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

impl From<TopicSubmissionError> for HandleRequestError {
    fn from(error: TopicSubmissionError) -> Self {
        match error {
            TopicSubmissionError::CommandQueueFull => Self::CommandQueueFull,
            TopicSubmissionError::BrokerClosed => Self::BrokerClosed,
            TopicSubmissionError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}

impl From<DisconnectionSubmissionError> for HandleRequestError {
    fn from(error: DisconnectionSubmissionError) -> Self {
        match error {
            DisconnectionSubmissionError::CommandQueueFull => Self::CommandQueueFull,
            DisconnectionSubmissionError::BrokerClosed => Self::BrokerClosed,
            DisconnectionSubmissionError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}

impl From<PermissionSubmissionError> for HandleRequestError {
    fn from(error: PermissionSubmissionError) -> Self {
        match error {
            PermissionSubmissionError::CommandQueueFull => Self::CommandQueueFull,
            PermissionSubmissionError::BrokerClosed => Self::BrokerClosed,
            PermissionSubmissionError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}
