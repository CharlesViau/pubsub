use crate::fixtures::quantization::*;
use protocol::quantization::DecodeError;

#[test]
fn independent_little_endian_bytes_reconstruct_the_expected_negative_value() {
    let codec = a_quantized_float_codec().build();

    let decoded = codec.decode(GOLDEN_BYTES);

    assert_eq!(decoded.unwrap(), GOLDEN_VALUE);
}

#[test]
fn codes_beyond_the_configured_levels_are_rejected() {
    let codec = a_quantized_float_codec().build();

    let results = [LAST_DEFAULT_CODE + 1, u16::MAX].map(|code| codec.decode(code.to_le_bytes()));

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(DecodeError::InvalidCode)))
    );
}

#[test]
fn a_nondivisible_range_keeps_its_exact_final_endpoint() {
    let codec = a_quantized_float_codec()
        .with_range(0.0..=1.0)
        .with_step(0.3)
        .build();

    let maximum = codec.decode([4, 0]).unwrap();
    let nearest = codec.encode(0.99).unwrap();
    let unused = codec.decode([5, 0]);

    assert_eq!(maximum, 1.0);
    assert_eq!(nearest, [4, 0]);
    assert_eq!(unused, Err(DecodeError::InvalidCode));
}

#[test]
fn a_regular_level_rounded_to_the_maximum_does_not_create_a_duplicate_code() {
    let codec = a_quantized_float_codec()
        .with_range(0.0..=0.3)
        .with_step(0.1)
        .build();

    let maximum = codec.decode([3, 0]).unwrap();
    let encoded = codec.encode(0.3).unwrap();
    let unused = codec.decode([4, 0]);

    assert_eq!(maximum, 0.3);
    assert_eq!(encoded, [3, 0]);
    assert_eq!(unused, Err(DecodeError::InvalidCode));
}

#[test]
fn a_step_larger_than_the_range_keeps_only_the_two_endpoints() {
    let codec = a_quantized_float_codec()
        .with_range(0.0..=1.0)
        .with_step(2.0)
        .build();

    let decoded = [[0, 0], [1, 0]].map(|bytes| codec.decode(bytes).unwrap());
    let unused = codec.decode([2, 0]);

    assert_eq!(decoded, [0.0, 1.0]);
    assert_eq!(unused, Err(DecodeError::InvalidCode));
}

#[test]
fn every_two_byte_code_round_trips_when_all_levels_are_used() {
    let codec = a_quantized_float_codec()
        .with_range(0.0..=f32::from(u16::MAX))
        .with_step(1.0)
        .build();

    let mismatched_code = (0..=u16::MAX).find(|code| {
        let bytes = code.to_le_bytes();
        let value = codec.decode(bytes).unwrap();
        codec.encode(value).unwrap() != bytes
    });

    assert_eq!(mismatched_code, None);
}
