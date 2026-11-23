use protocol::quantization::{ConfigurationError, FallbackF32Codec};
use std::ops::RangeInclusive;

pub const MINIMUM_VALUE: f32 = 0.0;
pub const MAXIMUM_VALUE: f32 = 100.0;
pub const QUANTIZATION_STEP: f64 = 0.01;
pub const RAW_VALUE: f32 = 2000.45;
pub const RAW_BYTES: [u8; 5] = [1, 0x66, 0x0e, 0xfa, 0x44];
pub const QUANTIZED_VALUE: f32 = 42.42;
pub const QUANTIZED_BYTES: [u8; 3] = [0, 0x92, 0x10];
pub const UNKNOWN_REPRESENTATION: u8 = 2;

pub fn a_fallback_float_codec() -> FallbackFloatCodecBuilder {
    FallbackFloatCodecBuilder {
        range: MINIMUM_VALUE..=MAXIMUM_VALUE,
        step: QUANTIZATION_STEP,
    }
}

pub struct FallbackFloatCodecBuilder {
    range: RangeInclusive<f32>,
    step: f64,
}

impl FallbackFloatCodecBuilder {
    pub fn with_range(mut self, range: RangeInclusive<f32>) -> Self {
        self.range = range;
        self
    }

    pub fn with_step(mut self, step: f64) -> Self {
        self.step = step;
        self
    }

    pub fn build(self) -> FallbackF32Codec {
        self.try_build()
            .expect("the fixture fallback codec is valid")
    }

    pub fn try_build(self) -> Result<FallbackF32Codec, ConfigurationError> {
        FallbackF32Codec::new(self.range, self.step)
    }
}

pub fn finite_out_of_range_values() -> [f32; 4] {
    [RAW_VALUE, -RAW_VALUE, f32::MIN, f32::MAX]
}

pub fn raw_payload_for(value: f32) -> [u8; 5] {
    let mut payload = [1, 0, 0, 0, 0];
    payload[1..].copy_from_slice(&value.to_le_bytes());
    payload
}

pub fn truncated_payloads() -> Vec<Vec<u8>> {
    [QUANTIZED_BYTES.as_slice(), RAW_BYTES.as_slice()]
        .into_iter()
        .flat_map(|payload| (0..payload.len()).map(|length| payload[..length].to_vec()))
        .collect()
}

pub fn payloads_with_trailing_bytes() -> [Vec<u8>; 2] {
    [QUANTIZED_BYTES.as_slice(), RAW_BYTES.as_slice()].map(|payload| [payload, &[0]].concat())
}
