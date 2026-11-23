use crate::fixtures::quantization::fallback::*;
use crate::fixtures::quantization::non_finite_values;
use protocol::quantization::{ConfigurationError, EncodeError};

#[test]
fn a_finite_out_of_range_value_uses_the_tagged_raw_float_bytes() {
    let codec = a_fallback_float_codec().build();

    let encoded = codec.encode(RAW_VALUE).unwrap();

    assert_eq!(encoded.as_bytes(), RAW_BYTES);
}

#[test]
fn an_in_range_value_uses_the_tagged_quantized_bytes() {
    let codec = a_fallback_float_codec().build();

    let encoded = codec.encode(QUANTIZED_VALUE).unwrap();

    assert_eq!(encoded.as_bytes(), QUANTIZED_BYTES);
}

#[test]
fn an_in_range_value_between_levels_is_quantized_instead_of_falling_back() {
    let codec = a_fallback_float_codec().build();

    let encoded = codec.encode(1.234).unwrap();
    let decoded = codec.decode(encoded.as_bytes()).unwrap();

    assert_eq!(encoded.as_bytes(), [0, 0x7b, 0]);
    assert_eq!(decoded, 1.23);
}

#[test]
fn both_inclusive_endpoints_keep_the_three_byte_representation() {
    let codec = a_fallback_float_codec().build();

    let encoded = [MINIMUM_VALUE, MAXIMUM_VALUE].map(|value| codec.encode(value).unwrap());

    assert_eq!(encoded[0].as_bytes(), [0, 0, 0]);
    assert_eq!(encoded[1].as_bytes(), [0, 0x10, 0x27]);
}

#[test]
fn finite_out_of_range_values_preserve_their_exact_bits() {
    let codec = a_fallback_float_codec().build();
    let values = finite_out_of_range_values();

    let results = values.map(|value| {
        let encoded = codec.encode(value).unwrap();
        let decoded = codec.decode(encoded.as_bytes()).unwrap();
        (encoded.as_bytes().len(), decoded.to_bits())
    });

    assert_eq!(
        results,
        values.map(|value| (RAW_BYTES.len(), value.to_bits()))
    );
}

#[test]
fn non_finite_values_never_use_the_raw_fallback() {
    let codec = a_fallback_float_codec().build();

    let results = non_finite_values().map(|value| codec.encode(value));

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(EncodeError::NonFiniteValue)))
    );
}

#[test]
fn invalid_quantization_configuration_is_still_rejected() {
    let result = a_fallback_float_codec().with_step(0.0).try_build();

    assert!(matches!(result, Err(ConfigurationError::InvalidStep)));
}
