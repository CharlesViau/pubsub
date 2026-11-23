use super::{ReceiveError, RequestError};
use crate::quic::{
    CloseReason, ConnectionError, ReadFrameError, ReceiveDeliveryError, ReceiveFrameError,
    RequestExchangeError, WriteError,
};

impl From<RequestExchangeError> for RequestError {
    fn from(error: RequestExchangeError) -> Self {
        match error {
            RequestExchangeError::Connection(connection) => connection.into(),
            RequestExchangeError::Encode(encode) => encode.into(),
            RequestExchangeError::Write(write) => write.into(),
            RequestExchangeError::Read(read) => read.into(),
            RequestExchangeError::Protocol(protocol) => protocol.into(),
            RequestExchangeError::Closed => Self::Closed,
            RequestExchangeError::TimedOut => Self::TimedOut,
            RequestExchangeError::RequestIdsExhausted => Self::RequestIdsExhausted,
            RequestExchangeError::AuthenticationRejected(reason) => {
                Self::AuthenticationRejected(reason)
            }
            RequestExchangeError::PublishRejected(reason) => Self::PublishRejected(reason),
            RequestExchangeError::SubscriptionRejected(reason) => {
                Self::SubscriptionRejected(reason)
            }
            RequestExchangeError::PublicationPermissionRejected(reason) => {
                Self::PublicationPermissionRejected(reason)
            }
            RequestExchangeError::TopicRejected(reason) => Self::TopicRejected(reason),
            RequestExchangeError::DisconnectRejected(reason) => Self::DisconnectRejected(reason),
        }
    }
}

impl From<ConnectionError> for RequestError {
    fn from(error: ConnectionError) -> Self {
        CloseReason::from_connection_error(&error)
            .map(Self::from)
            .unwrap_or(Self::Connection(error))
    }
}

impl From<ReadFrameError> for RequestError {
    fn from(error: ReadFrameError) -> Self {
        CloseReason::from_read_error(&error)
            .map(Self::from)
            .unwrap_or(Self::Read(error))
    }
}

impl From<WriteError> for RequestError {
    fn from(error: WriteError) -> Self {
        CloseReason::from_write_error(&error)
            .map(Self::from)
            .unwrap_or(Self::Write(error))
    }
}

impl From<ConnectionError> for ReceiveError {
    fn from(error: ConnectionError) -> Self {
        CloseReason::from_connection_error(&error)
            .map(Self::from)
            .unwrap_or(Self::Connection(error))
    }
}

impl From<ReadFrameError> for ReceiveError {
    fn from(error: ReadFrameError) -> Self {
        CloseReason::from_read_error(&error)
            .map(Self::from)
            .unwrap_or(Self::Read(error))
    }
}

impl From<ReceiveFrameError> for ReceiveError {
    fn from(error: ReceiveFrameError) -> Self {
        match error {
            ReceiveFrameError::Connection(connection) => connection.into(),
            ReceiveFrameError::Read(read) => read.into(),
        }
    }
}

impl From<ReceiveDeliveryError> for ReceiveError {
    fn from(error: ReceiveDeliveryError) -> Self {
        match error {
            ReceiveDeliveryError::Connection(connection) => connection.into(),
            ReceiveDeliveryError::Frame(frame) => frame.into(),
            ReceiveDeliveryError::Protocol(protocol) => protocol.into(),
            ReceiveDeliveryError::Closed => Self::Closed,
        }
    }
}

impl From<CloseReason> for RequestError {
    fn from(reason: CloseReason) -> Self {
        match reason {
            CloseReason::ResynchronizationRequired => Self::ResynchronizationRequired,
            CloseReason::AuthenticationExpired => Self::AuthenticationExpired,
            CloseReason::DisconnectedByService => Self::DisconnectedByService,
        }
    }
}

impl From<CloseReason> for ReceiveError {
    fn from(reason: CloseReason) -> Self {
        match reason {
            CloseReason::ResynchronizationRequired => Self::ResynchronizationRequired,
            CloseReason::AuthenticationExpired => Self::AuthenticationExpired,
            CloseReason::DisconnectedByService => Self::DisconnectedByService,
        }
    }
}
