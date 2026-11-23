pub mod fallback;

use protocol::quantization::{ConfigurationError, QuantizedF32Codec};
use std::ops::RangeInclusive;

pub const MINIMUM_VALUE: f32 = -100.0;
pub const MAXIMUM_VALUE: f32 = 100.0;
pub const QUANTIZATION_STEP: f64 = 0.25;
pub const GOLDEN_VALUE: f32 = -27.25;
pub const GOLDEN_BYTES: [u8; 2] = [0x23, 0x01];
pub const LAST_DEFAULT_CODE: u16 = 800;
pub const HIGH_OFFSET: f32 = 1_000_000.0;
pub const FIRST_F32_WITH_SPACING_TWO: f32 = 16_777_216.0;
const SAMPLE_INTERVALS: u32 = 6_400;

pub fn a_quantized_float_codec() -> QuantizedFloatCodecBuilder {
    QuantizedFloatCodecBuilder {
        range: MINIMUM_VALUE..=MAXIMUM_VALUE,
        step: QUANTIZATION_STEP,
    }
}

pub struct QuantizedFloatCodecBuilder {
    range: RangeInclusive<f32>,
    step: f64,
}

impl QuantizedFloatCodecBuilder {
    pub fn with_range(mut self, range: RangeInclusive<f32>) -> Self {
        self.range = range;
        self
    }

    pub fn with_step(mut self, step: f64) -> Self {
        self.step = step;
        self
    }

    pub fn build(self) -> QuantizedF32Codec {
        self.try_build().expect("the fixture quantization is valid")
    }

    pub fn try_build(self) -> Result<QuantizedF32Codec, ConfigurationError> {
        QuantizedF32Codec::new(self.range, self.step)
    }
}

pub fn non_finite_values() -> [f32; 3] {
    [f32::NAN, f32::INFINITY, f32::NEG_INFINITY]
}

pub fn non_finite_ranges() -> Vec<RangeInclusive<f32>> {
    non_finite_values()
        .into_iter()
        .flat_map(|value| [value..=MAXIMUM_VALUE, MINIMUM_VALUE..=value])
        .collect()
}

pub fn invalid_ranges() -> [RangeInclusive<f32>; 2] {
    [MAXIMUM_VALUE..=MINIMUM_VALUE, MINIMUM_VALUE..=MINIMUM_VALUE]
}

pub fn invalid_steps() -> [f64; 5] {
    [
        0.0,
        -QUANTIZATION_STEP,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ]
}

pub fn values_outside_the_range() -> [f32; 2] {
    [
        MINIMUM_VALUE - QUANTIZATION_STEP as f32,
        MAXIMUM_VALUE + QUANTIZATION_STEP as f32,
    ]
}

pub fn values_across(range: RangeInclusive<f32>) -> impl Iterator<Item = f32> {
    let minimum = f64::from(*range.start());
    let span = f64::from(*range.end()) - minimum;
    (0..=SAMPLE_INTERVALS).map(move |sample| {
        (minimum + span * f64::from(sample) / f64::from(SAMPLE_INTERVALS)) as f32
    })
}
