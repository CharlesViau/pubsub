use crate::fixtures::{MAXIMUM_VALUE, MINIMUM_VALUE, QUANTIZATION_STEP, evenly_spaced_values};
use protocol::quantization::{EncodedF32, FallbackF32Codec};

pub(super) struct FallbackBatch {
    pub encoder: FallbackF32Codec,
    pub decoder: FallbackF32Codec,
    pub values: Vec<f32>,
    pub encoded_values: Vec<EncodedF32>,
}

pub(super) fn an_in_range_batch() -> FallbackBatch {
    prepare_batch(evenly_spaced_values())
}

pub(super) fn an_out_of_range_batch() -> FallbackBatch {
    let range_width = MAXIMUM_VALUE - MINIMUM_VALUE;
    let values = evenly_spaced_values()
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            if index % 2 == 0 {
                MINIMUM_VALUE - range_width - value
            } else {
                MAXIMUM_VALUE + range_width + value
            }
        })
        .collect();
    prepare_batch(values)
}

fn prepare_batch(values: Vec<f32>) -> FallbackBatch {
    let encoder = a_fallback_codec();
    let decoder = a_fallback_codec();
    let encoded_values = values
        .iter()
        .map(|value| encoder.encode(*value).expect("the fixture value is finite"))
        .collect();
    FallbackBatch {
        encoder,
        decoder,
        values,
        encoded_values,
    }
}

fn a_fallback_codec() -> FallbackF32Codec {
    FallbackF32Codec::new(MINIMUM_VALUE..=MAXIMUM_VALUE, QUANTIZATION_STEP)
        .expect("the fixture range and step fit in u16")
}
