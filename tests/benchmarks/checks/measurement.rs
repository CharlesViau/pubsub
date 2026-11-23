use crate::measurement::LatencyHistogram;
use std::time::Duration;

const MEDIAN: u32 = 50;
const MINIMUM: u32 = 0;
const MAXIMUM: u32 = 100;
const INVALID_PERCENTILE: u32 = 101;
const FIRST_COARSE_BUCKET_START_NS: u64 = 128;
const FIRST_COARSE_BUCKET_END_NS: u64 = 129;

#[test]
fn an_empty_histogram_has_no_percentile() {
    let histogram = LatencyHistogram::default();

    let median = histogram.percentile_upper_bound(MEDIAN);

    assert_eq!(median, None);
}

#[test]
fn recording_counts_each_sample_including_repeated_values() {
    let histogram = recorded(&[10, 10, 20]);

    let count = histogram.count();

    assert_eq!(count, 3);
}

#[test]
fn zero_nanoseconds_is_represented_exactly() {
    let histogram = recorded(&[0]);

    let median = histogram.percentile_upper_bound(MEDIAN);

    assert_eq!(median, Some(Duration::ZERO));
}

#[test]
fn the_median_uses_the_nearest_rank() {
    let histogram = recorded(&[10, 40, 20, 30]);

    let median = histogram.percentile_upper_bound(MEDIAN);

    assert_eq!(median, Some(Duration::from_nanos(20)));
}

#[test]
fn coarse_values_report_the_inclusive_bucket_upper_bound() {
    let histogram = recorded(&[FIRST_COARSE_BUCKET_START_NS]);

    let median = histogram.percentile_upper_bound(MEDIAN);

    assert_eq!(
        median,
        Some(Duration::from_nanos(FIRST_COARSE_BUCKET_END_NS))
    );
}

#[test]
fn the_zero_percentile_selects_the_smallest_recorded_bucket() {
    let histogram = recorded(&[30, 20, 10]);

    let minimum = histogram.percentile_upper_bound(MINIMUM);

    assert_eq!(minimum, Some(Duration::from_nanos(10)));
}

#[test]
fn the_hundredth_percentile_selects_the_largest_recorded_bucket() {
    let histogram = recorded(&[30, 20, 10]);

    let maximum = histogram.percentile_upper_bound(MAXIMUM);

    assert_eq!(maximum, Some(Duration::from_nanos(30)));
}

#[test]
fn percentiles_above_one_hundred_are_rejected() {
    let histogram = recorded(&[10]);

    let invalid = histogram.percentile_upper_bound(INVALID_PERCENTILE);

    assert_eq!(invalid, None);
}

#[test]
fn the_largest_nanosecond_value_remains_representable() {
    let histogram = recorded(&[u64::MAX]);

    let maximum = histogram.percentile_upper_bound(MAXIMUM);

    assert_eq!(maximum, Some(Duration::from_nanos(u64::MAX)));
}

#[test]
fn merging_combines_counts_and_order_statistics() {
    let mut histogram = recorded(&[10, 40]);
    let other = recorded(&[20, 30]);

    histogram.merge(&other);
    let count = histogram.count();
    let median = histogram.percentile_upper_bound(MEDIAN);

    assert_eq!(count, 4);
    assert_eq!(median, Some(Duration::from_nanos(20)));
}

fn recorded(nanoseconds: &[u64]) -> LatencyHistogram {
    let mut histogram = LatencyHistogram::default();
    for &nanoseconds in nanoseconds {
        histogram.record(Duration::from_nanos(nanoseconds));
    }
    histogram
}
