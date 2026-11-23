use crate::fixtures::quantization::fallback::*;
use crate::fixtures::quantization::non_finite_values;
use protocol::quantization::{DecodeError, FallbackDecodeError};

#[test]
fn every_truncated_representation_has_an_invalid_length() {
    let codec = a_fallback_float_codec().build();

    let results: Vec<_> = truncated_payloads()
        .iter()
        .map(|bytes| codec.decode(bytes))
        .collect();

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(FallbackDecodeError::InvalidLength)))
    );
}

#[test]
fn trailing_bytes_after_either_representation_are_rejected() {
    let codec = a_fallback_float_codec().build();

    let results = payloads_with_trailing_bytes().map(|bytes| codec.decode(&bytes));

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(FallbackDecodeError::InvalidLength)))
    );
}

#[test]
fn an_unknown_representation_tag_is_reported() {
    let codec = a_fallback_float_codec().build();

    let result = codec.decode(&[UNKNOWN_REPRESENTATION]);

    assert_eq!(
        result,
        Err(FallbackDecodeError::UnknownRepresentation(
            UNKNOWN_REPRESENTATION
        ))
    );
}

#[test]
fn non_finite_raw_payloads_are_rejected() {
    let codec = a_fallback_float_codec().build();

    let results = non_finite_values().map(|value| codec.decode(&raw_payload_for(value)));

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(FallbackDecodeError::NonFiniteValue)))
    );
}

#[test]
fn unused_quantized_codes_preserve_the_underlying_error() {
    let codec = a_fallback_float_codec().build();

    let results = [[0, 0x11, 0x27], [0, 0xff, 0xff]].map(|bytes| codec.decode(&bytes));

    assert!(results.iter().all(|result| matches!(
        result,
        Err(FallbackDecodeError::InvalidQuantizedValue(
            DecodeError::InvalidCode
        ))
    )));
}
