use crate::fixtures::quantization::*;
use protocol::quantization::ConfigurationError;

#[test]
fn non_finite_range_bounds_are_rejected() {
    let ranges = non_finite_ranges();

    let results: Vec<_> = ranges
        .into_iter()
        .map(|range| a_quantized_float_codec().with_range(range).try_build())
        .collect();

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(ConfigurationError::NonFiniteRange)))
    );
}

#[test]
fn reversed_and_equal_range_bounds_are_rejected() {
    let results =
        invalid_ranges().map(|range| a_quantized_float_codec().with_range(range).try_build());

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(ConfigurationError::InvalidRange)))
    );
}

#[test]
fn nonpositive_and_non_finite_steps_are_rejected() {
    let results = invalid_steps().map(|step| a_quantized_float_codec().with_step(step).try_build());

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(ConfigurationError::InvalidStep)))
    );
}

#[test]
fn regular_levels_and_a_final_endpoint_must_fit_in_two_bytes() {
    let first_excess_regular_level = f32::from(u16::MAX) + 1.0;
    let excess_final_endpoint = f32::from(u16::MAX) + 0.5;

    let results = [first_excess_regular_level, excess_final_endpoint].map(|maximum| {
        a_quantized_float_codec()
            .with_range(0.0..=maximum)
            .with_step(1.0)
            .try_build()
    });

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(ConfigurationError::TooManyLevels)))
    );
}

#[test]
fn steps_that_collapse_distinct_levels_to_the_same_float_are_rejected() {
    let range = FIRST_F32_WITH_SPACING_TWO..=FIRST_F32_WITH_SPACING_TWO + 4.0;

    let result = a_quantized_float_codec()
        .with_range(range)
        .with_step(1.0)
        .try_build();

    assert!(matches!(
        result,
        Err(ConfigurationError::InsufficientPrecision)
    ));
}

#[test]
fn an_overflowing_positive_level_count_is_rejected() {
    let result = a_quantized_float_codec()
        .with_step(f64::from_bits(1))
        .try_build();

    assert!(matches!(result, Err(ConfigurationError::TooManyLevels)));
}

#[test]
fn a_huge_step_keeps_both_endpoints_of_a_subnormal_range() {
    let minimum = f32::from_bits(1);
    let maximum = f32::from_bits(2);

    let codec = a_quantized_float_codec()
        .with_range(minimum..=maximum)
        .with_step(f64::MAX)
        .build();
    let encoded = [
        codec.encode(minimum).unwrap(),
        codec.encode(maximum).unwrap(),
    ];
    let decoded = codec.decode([1, 0]).unwrap();

    assert_eq!(encoded, [[0, 0], [1, 0]]);
    assert_eq!(decoded, maximum);
}
