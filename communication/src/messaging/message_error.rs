#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct MessageEncodeError(#[from] protocol::EncodeError);

impl MessageEncodeError {
    pub fn frame_too_large(length: usize, maximum: usize) -> Self {
        protocol::EncodeError::FrameTooLarge { length, maximum }.into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct MessageDecodeError(#[from] protocol::DecodeError);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct MessageError(#[from] protocol::ProtocolError);
