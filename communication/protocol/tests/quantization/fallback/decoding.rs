use crate::fixtures::quantization::fallback::*;

#[test]
fn independent_raw_bytes_reconstruct_the_original_float_bits() {
    let codec = a_fallback_float_codec().build();

    let decoded = codec.decode(&RAW_BYTES).unwrap();

    assert_eq!(decoded.to_bits(), RAW_VALUE.to_bits());
}

#[test]
fn independent_quantized_bytes_reconstruct_the_configured_level() {
    let codec = a_fallback_float_codec().build();

    let decoded = codec.decode(&QUANTIZED_BYTES).unwrap();

    assert_eq!(decoded, QUANTIZED_VALUE);
}

#[test]
fn raw_values_inside_the_range_keep_their_original_bits() {
    let codec = a_fallback_float_codec().build();
    let values = [1.234567, -0.0];

    let decoded = values.map(|value| codec.decode(&raw_payload_for(value)).unwrap().to_bits());

    assert_eq!(decoded, values.map(f32::to_bits));
}

#[test]
fn the_largest_quantized_code_is_not_reserved_for_the_fallback() {
    let codec = a_fallback_float_codec()
        .with_range(0.0..=f32::from(u16::MAX))
        .with_step(1.0)
        .build();

    let encoded = codec.encode(f32::from(u16::MAX)).unwrap();
    let decoded = codec.decode(&[0, 0xff, 0xff]).unwrap();

    assert_eq!(encoded.as_bytes(), [0, 0xff, 0xff]);
    assert_eq!(decoded, f32::from(u16::MAX));
}
