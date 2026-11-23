use crate::RequestId;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    #[error("decoding the server frame failed: {0}")]
    Decode(#[from] crate::DecodeError),
    #[error("the server frame is incomplete")]
    IncompleteFrame,
    #[error("the server frame contains trailing bytes")]
    TrailingBytes,
    #[error("the server sent an unexpected packet")]
    UnexpectedPacket,
    #[error("expected request identifier {expected:?}, received {received:?}")]
    UnexpectedRequestId {
        expected: RequestId,
        received: RequestId,
    },
    #[error("the delivery reliability does not match its channel")]
    UnexpectedReliability,
}
