#[path = "fixtures/traffic.rs"]
mod fixtures;

use crate::server::control::{parse_snapshot, snapshot_line};
use crate::traffic::TrafficMeasurement;
use crate::traffic::TrafficSample;
use fixtures::*;
use std::time::Duration;

#[test]
fn traffic_measurement_separates_setup_from_the_observed_interval() {
    let traffic =
        TrafficMeasurement::between(before_traffic(), after_traffic(), OBSERVATION_DURATION)
            .unwrap();

    assert_eq!(traffic.setup.udp_bytes_sent, 1_000);
    assert_eq!(traffic.udp_bytes_sent, 3_000);
    assert_eq!(traffic.udp_datagrams_sent, 20);
    assert_eq!(traffic.elapsed, OBSERVATION_DURATION);
}

#[test]
fn bandwidth_uses_elapsed_time_and_verified_delivery_count() {
    let traffic =
        TrafficMeasurement::between(before_traffic(), after_traffic(), OBSERVATION_DURATION)
            .unwrap();

    assert_eq!(traffic.bytes_per_delivery(6), Some(500.0));
    assert_eq!(traffic.udp_payload_mbps(), 0.012);
    assert_eq!(traffic.bytes_per_delivery(0), None);
}

#[test]
fn counters_that_move_backwards_are_rejected() {
    let result =
        TrafficMeasurement::between(after_traffic(), before_traffic(), OBSERVATION_DURATION);

    assert!(result.is_err());
}

#[test]
fn changing_connection_membership_invalidates_the_traffic_measurement() {
    let mut after = after_traffic();
    after.connections += 1;

    let result = TrafficMeasurement::between(before_traffic(), after, OBSERVATION_DURATION);

    assert!(result.is_err());
}

#[test]
fn a_zero_duration_cannot_produce_a_bandwidth_rate() {
    let result = TrafficMeasurement::between(before_traffic(), after_traffic(), Duration::ZERO);

    assert!(result.is_err());
}

#[test]
fn child_snapshot_messages_preserve_counters_and_the_observation_clock() {
    let sample = TrafficSample {
        counters: after_traffic(),
        elapsed: OBSERVATION_DURATION,
    };

    let line = snapshot_line(sample).unwrap();
    let decoded = parse_snapshot(&line).unwrap();

    assert_eq!(line, "TRAFFIC 4000 30 2 2000000000");
    assert_eq!(decoded.counters, sample.counters);
    assert_eq!(decoded.elapsed, sample.elapsed);
}

#[test]
fn malformed_child_snapshot_messages_are_rejected() {
    for line in [
        "READY 4000 30 2 2000000000",
        "TRAFFIC 4000 30 2",
        "TRAFFIC 4000 30 2 1 extra",
        "TRAFFIC -1 30 2 1",
    ] {
        let result = parse_snapshot(line);

        assert!(result.is_err());
    }
}
