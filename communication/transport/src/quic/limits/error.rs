#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConnectionLimitsError {
    #[error(
        "the receive window is {configured} bytes, but must hold a whole {minimum}-byte message"
    )]
    ReceiveWindowTooSmall { configured: usize, minimum: usize },
    #[error("the send window is {configured} bytes, but must hold a whole {minimum}-byte message")]
    SendWindowTooSmall { configured: usize, minimum: usize },
    #[error("the receive window of {0} bytes exceeds QUIC's representable limit")]
    ReceiveWindowTooLarge(usize),
    #[error("the keep-alive interval must be positive")]
    InvalidKeepAliveInterval,
    #[error("the idle timeout must be positive and representable in QUIC")]
    InvalidIdleTimeout,
    #[error("the keep-alive interval must be shorter than the idle timeout")]
    KeepAliveNotBelowIdleTimeout,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum LimitServerError {
    #[error(transparent)]
    Limits(#[from] ConnectionLimitsError),
    #[error("QUIC transport settings must have one strong owner when binding the server")]
    SharedTransportConfiguration,
}
