#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    #[error("frame length cannot be encoded")]
    LengthOverflow,
    #[error("frame length {length} exceeds maximum {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    #[error("cannot serialize frame: {0}")]
    Serialization(#[source] postcard::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("frame length cannot be represented")]
    LengthOverflow,
    #[error("invalid frame length for packet")]
    InvalidLength,
    #[error("frame length {length} exceeds maximum {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    #[error("unsupported protocol version {0}")]
    UnsupportedVersion(u8),
    #[error("invalid serialized frame: {0}")]
    InvalidMessage(#[source] postcard::Error),
}
