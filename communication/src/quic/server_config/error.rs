use crate::quic::{ConnectionLimitsError, LimitServerError};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ServerCommunicationConfigError {
    #[error(
        "the frame limit is {configured} bytes, but control frames and minimum publications require {minimum}"
    )]
    FrameLimitTooSmall { configured: usize, minimum: usize },
    #[error(transparent)]
    ConnectionLimits(#[from] ConnectionLimitsError),
    #[error("the first request timeout must be positive and representable as a deadline")]
    InvalidFirstRequestTimeout,
    #[error("the frame completion timeout must be positive and representable as a deadline")]
    InvalidFrameCompletionTimeout,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigureServerError {
    #[error("invalid QUIC communication configuration: {0}")]
    Configuration(#[from] ServerCommunicationConfigError),
    #[error("QUIC transport settings must have one strong owner when binding the server")]
    SharedTransportConfiguration,
}

impl From<LimitServerError> for ConfigureServerError {
    fn from(error: LimitServerError) -> Self {
        match error {
            LimitServerError::Limits(error) => Self::Configuration(error.into()),
            LimitServerError::SharedTransportConfiguration => Self::SharedTransportConfiguration,
        }
    }
}
