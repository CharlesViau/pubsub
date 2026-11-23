mod error;
mod fallback;
mod grid;

pub use error::{ConfigurationError, DecodeError, EncodeError};
pub use fallback::{EncodedF32, FallbackDecodeError, FallbackF32Codec};

use grid::QuantizationGrid;
use std::ops::RangeInclusive;

#[derive(Debug, Clone, Copy)]
pub struct QuantizedF32Codec {
    grid: QuantizationGrid,
}

impl QuantizedF32Codec {
    pub fn new(range: RangeInclusive<f32>, step: f64) -> Result<Self, ConfigurationError> {
        Ok(Self {
            grid: QuantizationGrid::new(range, step)?,
        })
    }

    pub fn encode(&self, value: f32) -> Result<[u8; 2], EncodeError> {
        if !value.is_finite() {
            return Err(EncodeError::NonFiniteValue);
        }
        if !self.grid.contains(value) {
            return Err(EncodeError::OutOfRange);
        }

        Ok(self.grid.nearest_code(value).to_le_bytes())
    }

    pub fn decode(&self, bytes: [u8; 2]) -> Result<f32, DecodeError> {
        let code = u16::from_le_bytes(bytes);
        if code > self.grid.last_code() {
            return Err(DecodeError::InvalidCode);
        }

        Ok(self.grid.reconstruct(code))
    }

    pub fn max_error(&self) -> f64 {
        self.grid.max_error()
    }
}
