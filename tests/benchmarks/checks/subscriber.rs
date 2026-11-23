#[path = "fixtures/subscriber.rs"]
mod fixtures;

use fixtures::{
    DURING_DRAIN, DURING_MEASUREMENT, DURING_WARMUP, MEASUREMENT_END, MEASUREMENT_START, START,
    an_unreliable_delivery_with_a_wrong_scheduled_timestamp, measurements_for,
};

#[test]
fn warmup_backlog_counts_as_an_actual_measurement_window_arrival() {
    let result = measurements_for(&[(START, DURING_MEASUREMENT)]);

    assert_eq!(
        (
            result.reliable.window_arrivals,
            result.reliable.measured_deliveries,
            result.reliable.window_deliveries,
            result.reliable.send_latency.count(),
        ),
        (1, 0, 0, 0),
    );
}

#[test]
fn warmup_and_drain_arrivals_are_excluded_from_actual_window_throughput() {
    let result = measurements_for(&[(START, DURING_WARMUP), (MEASUREMENT_START, DURING_DRAIN)]);

    assert_eq!(
        (
            result.reliable.window_arrivals,
            result.reliable.measured_deliveries,
            result.reliable.window_deliveries,
            result.reliable.send_latency.count(),
        ),
        (0, 1, 0, 1),
    );
}

#[test]
fn actual_window_arrivals_include_the_start_and_exclude_the_end() {
    let result = measurements_for(&[
        (START, MEASUREMENT_START),
        (MEASUREMENT_START, MEASUREMENT_END),
    ]);

    assert_eq!(result.reliable.window_arrivals, 1);
}

#[test]
fn a_forged_schedule_cannot_move_a_measured_datagram_into_warmup() {
    let (observed, result) = an_unreliable_delivery_with_a_wrong_scheduled_timestamp();

    assert_eq!(
        (
            observed,
            result.unreliable.received,
            result.unreliable.window_arrivals
        ),
        (
            Err("the scheduled timestamp does not match the publication sequence".into()),
            vec![0],
            0
        ),
    );
}
