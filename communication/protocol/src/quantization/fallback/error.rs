use super::super::DecodeError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FallbackDecodeError {
    #[error("encoded float length does not match its representation")]
    InvalidLength,
    #[error("unknown float representation {0}")]
    UnknownRepresentation(u8),
    #[error("invalid quantized float: {0}")]
    InvalidQuantizedValue(#[source] DecodeError),
    #[error("encoded float must be finite")]
    NonFiniteValue,
}
