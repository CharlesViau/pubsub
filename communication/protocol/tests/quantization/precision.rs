use crate::fixtures::quantization::*;

#[test]
fn an_exact_grid_reports_half_its_step_as_the_maximum_error() {
    let codec = a_quantized_float_codec().build();

    let maximum_error = codec.max_error();

    assert_eq!(maximum_error, QUANTIZATION_STEP / 2.0);
}

#[test]
fn the_error_bound_includes_rounding_of_reconstructed_float_levels() {
    let codec = a_quantized_float_codec()
        .with_range(HIGH_OFFSET..=HIGH_OFFSET + 1.0)
        .with_step(0.15)
        .build();

    let maximum_error = codec.max_error();

    assert_eq!(maximum_error, 0.09375);
}

#[test]
fn values_across_the_default_range_stay_within_the_reported_error_bound() {
    let codec = a_quantized_float_codec().build();

    let maximum_error = values_across(MINIMUM_VALUE..=MAXIMUM_VALUE)
        .map(|value| {
            let reconstructed = codec.decode(codec.encode(value).unwrap()).unwrap();
            (f64::from(reconstructed) - f64::from(value)).abs()
        })
        .fold(0.0, f64::max);

    assert_eq!(maximum_error, QUANTIZATION_STEP / 2.0);
    assert!(maximum_error <= codec.max_error());
}

#[test]
fn a_decimal_grid_stays_within_its_error_bound_across_the_range() {
    let range = -1.0..=1.0;
    let codec = a_quantized_float_codec()
        .with_range(range.clone())
        .with_step(0.03)
        .build();

    let maximum_error = values_across(range)
        .map(|value| {
            let reconstructed = codec.decode(codec.encode(value).unwrap()).unwrap();
            (f64::from(reconstructed) - f64::from(value)).abs()
        })
        .fold(0.0, f64::max);

    assert!(maximum_error <= codec.max_error());
}
