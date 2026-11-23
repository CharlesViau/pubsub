#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct MessageEncodeError(#[from] protocol::EncodeError);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct MessageDecodeError(#[from] protocol::DecodeError);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct MessageError(#[from] protocol::ProtocolError);
