use crate::DecodeError;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServerProtocolError {
    #[error("decoding what the client sent failed: {0}")]
    Decode(#[from] DecodeError),
    #[error("the client sent an unexpected packet")]
    UnexpectedPacket,
}
