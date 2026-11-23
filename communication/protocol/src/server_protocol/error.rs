use crate::{DecodeError, RequestId};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServerProtocolError {
    #[error("decoding the client frame failed: {0}")]
    Decode(#[from] DecodeError),
    #[error("the client sent an unexpected packet")]
    UnexpectedPacket,
    #[error("the client frame is incomplete")]
    IncompleteFrame,
    #[error("the client frame contains trailing bytes")]
    TrailingBytes,
    #[error("expected request identifier {expected:?}, received {received:?}")]
    UnexpectedRequestId {
        expected: RequestId,
        received: RequestId,
    },
    #[error("the publication reliability does not match its channel")]
    UnexpectedReliability,
}
