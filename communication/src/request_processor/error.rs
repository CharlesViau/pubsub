use crate::{MessageDecodeError, MessageEncodeError};
use protocol::ServerProtocolError;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RequestProcessingError {
    #[error("invalid request: {0}")]
    Decode(#[from] MessageDecodeError),
    #[error("the message is not supported by this request handler")]
    UnexpectedRequest,
    #[error("cannot encode the response to {consumed} consumed bytes: {source}")]
    EncodeResponse {
        consumed: usize,
        #[source]
        source: MessageEncodeError,
    },
}

impl From<ServerProtocolError> for RequestProcessingError {
    fn from(error: ServerProtocolError) -> Self {
        match error {
            ServerProtocolError::Decode(error) => Self::Decode(error.into()),
            ServerProtocolError::IncompleteFrame | ServerProtocolError::TrailingBytes => {
                Self::Decode(protocol::DecodeError::InvalidLength.into())
            }
            ServerProtocolError::UnexpectedPacket
            | ServerProtocolError::UnexpectedRequestId { .. }
            | ServerProtocolError::UnexpectedReliability => Self::UnexpectedRequest,
        }
    }
}
