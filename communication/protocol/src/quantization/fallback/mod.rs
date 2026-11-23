mod encoded;
mod error;

pub use encoded::EncodedF32;
pub use error::FallbackDecodeError;

use super::{ConfigurationError, EncodeError, QuantizedF32Codec};
use encoded::{QUANTIZED_TAG, RAW_F32_TAG};
use std::ops::RangeInclusive;

#[derive(Debug, Clone, Copy)]
pub struct FallbackF32Codec {
    quantized: QuantizedF32Codec,
}

impl FallbackF32Codec {
    pub fn new(range: RangeInclusive<f32>, step: f64) -> Result<Self, ConfigurationError> {
        Ok(Self {
            quantized: QuantizedF32Codec::new(range, step)?,
        })
    }

    pub fn encode(&self, value: f32) -> Result<EncodedF32, EncodeError> {
        match self.quantized.encode(value) {
            Ok(bytes) => Ok(EncodedF32::quantized(bytes)),
            Err(EncodeError::OutOfRange) => Ok(EncodedF32::raw(value)),
            Err(error) => Err(error),
        }
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<f32, FallbackDecodeError> {
        let (&tag, payload) = bytes
            .split_first()
            .ok_or(FallbackDecodeError::InvalidLength)?;

        match tag {
            QUANTIZED_TAG => self.decode_quantized(payload),
            RAW_F32_TAG => decode_raw(payload),
            unknown => Err(FallbackDecodeError::UnknownRepresentation(unknown)),
        }
    }

    fn decode_quantized(&self, payload: &[u8]) -> Result<f32, FallbackDecodeError> {
        let bytes = payload
            .try_into()
            .map_err(|_| FallbackDecodeError::InvalidLength)?;
        self.quantized
            .decode(bytes)
            .map_err(FallbackDecodeError::InvalidQuantizedValue)
    }
}

fn decode_raw(payload: &[u8]) -> Result<f32, FallbackDecodeError> {
    let bytes = payload
        .try_into()
        .map_err(|_| FallbackDecodeError::InvalidLength)?;
    let value = f32::from_le_bytes(bytes);
    if !value.is_finite() {
        return Err(FallbackDecodeError::NonFiniteValue);
    }

    Ok(value)
}
