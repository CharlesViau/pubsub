#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigurationError {
    #[error("quantization range bounds must be finite")]
    NonFiniteRange,
    #[error("quantization range minimum must be less than its maximum")]
    InvalidRange,
    #[error("quantization step must be finite and positive")]
    InvalidStep,
    #[error("quantization range and step require more than 65536 levels")]
    TooManyLevels,
    #[error("quantization step produces levels indistinguishable as f32 values")]
    InsufficientPrecision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    #[error("quantized value must be finite")]
    NonFiniteValue,
    #[error("value is outside the configured quantization range")]
    OutOfRange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("quantized code is outside the configured quantization range")]
    InvalidCode,
}
