use protocol::quantization::QuantizedF32Codec;

const VALUES_PER_BATCH: usize = 1024;
pub(super) const MINIMUM_VALUE: f32 = 0.0;
pub(super) const MAXIMUM_VALUE: f32 = 100.0;
pub(super) const QUANTIZATION_STEP: f64 = 0.01;

pub struct QuantizationBatch {
    pub codec: QuantizedF32Codec,
    pub values: Vec<f32>,
    pub raw_bytes: Vec<[u8; size_of::<f32>()]>,
    pub quantized_bytes: Vec<[u8; size_of::<u16>()]>,
}

pub fn a_quantization_batch() -> QuantizationBatch {
    let codec = QuantizedF32Codec::new(MINIMUM_VALUE..=MAXIMUM_VALUE, QUANTIZATION_STEP)
        .expect("the fixture range and step fit in u16");
    let values = evenly_spaced_values();
    let raw_bytes = values.iter().map(|value| value.to_le_bytes()).collect();
    let quantized_bytes = values
        .iter()
        .map(|value| codec.encode(*value).expect("the fixture value is in range"))
        .collect();
    QuantizationBatch {
        codec,
        values,
        raw_bytes,
        quantized_bytes,
    }
}

pub(super) fn evenly_spaced_values() -> Vec<f32> {
    (0..VALUES_PER_BATCH)
        .map(|index| {
            MINIMUM_VALUE
                + (MAXIMUM_VALUE - MINIMUM_VALUE) * index as f32 / (VALUES_PER_BATCH - 1) as f32
        })
        .collect()
}
