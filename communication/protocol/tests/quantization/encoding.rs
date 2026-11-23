use crate::fixtures::quantization::*;
use protocol::quantization::EncodeError;

#[test]
fn a_negative_value_encodes_as_two_little_endian_bytes() {
    let codec = a_quantized_float_codec().build();

    let encoded = codec.encode(GOLDEN_VALUE);

    assert_eq!(encoded.unwrap(), GOLDEN_BYTES);
}

#[test]
fn both_inclusive_endpoints_have_exact_codes() {
    let codec = a_quantized_float_codec().build();

    let encoded = [MINIMUM_VALUE, MAXIMUM_VALUE].map(|value| codec.encode(value).unwrap());

    assert_eq!(encoded, [[0, 0], [0x20, 0x03]]);
}

#[test]
fn values_are_rounded_to_the_nearest_level() {
    let codec = a_quantized_float_codec().build();

    let encoded = [-99.9, -99.8].map(|value| codec.encode(value).unwrap());

    assert_eq!(encoded, [[0, 0], [1, 0]]);
}

#[test]
fn halfway_values_choose_the_higher_code_on_both_sides_of_zero() {
    let codec = a_quantized_float_codec().build();

    let encoded = [-0.125, 0.125].map(|value| codec.encode(value).unwrap());

    assert_eq!(encoded, [[0x90, 0x01], [0x91, 0x01]]);
}

#[test]
fn nearest_level_selection_uses_reconstructed_float_values() {
    let codec = a_quantized_float_codec()
        .with_range(HIGH_OFFSET..=HIGH_OFFSET + 1.0)
        .with_step(0.15)
        .build();

    let encoded = codec.encode(HIGH_OFFSET + 0.0625).unwrap();

    assert_eq!(encoded, [1, 0]);
}

#[test]
fn non_finite_values_are_rejected() {
    let codec = a_quantized_float_codec().build();

    let results = non_finite_values().map(|value| codec.encode(value));

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(EncodeError::NonFiniteValue)))
    );
}

#[test]
fn values_outside_the_inclusive_range_are_rejected() {
    let codec = a_quantized_float_codec().build();

    let results = values_outside_the_range().map(|value| codec.encode(value));

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(EncodeError::OutOfRange)))
    );
}
