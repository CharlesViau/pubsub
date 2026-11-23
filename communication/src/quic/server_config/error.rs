#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ServerCommunicationConfigError {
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
    #[error("the keep-alive interval must be positive")]
    InvalidKeepAliveInterval,
    #[error("the idle timeout must be positive and representable in QUIC")]
    InvalidIdleTimeout,
    #[error("the keep-alive interval must be shorter than the idle timeout")]
    KeepAliveNotBelowIdleTimeout,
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
