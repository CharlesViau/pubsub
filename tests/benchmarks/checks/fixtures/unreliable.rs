use crate::config::Config;
use crate::measurement::LatencyHistogram;
use crate::report::Report;
use crate::report_checks::fixtures::{a_completed_run, a_config, a_terminal_exchange};
use crate::schedule::Schedule;
use crate::verification::SequenceTracker;
use crate::workload::RunResult;
use crate::workload::subscriber::DeliveryMeasurements;
use communication::{Reliability, TopicId};
use std::time::{Duration, Instant};

pub const TOPIC: TopicId = TopicId(1);
pub const SPARSE_TOPICS: usize = 65_536;
const PLANNED_SEQUENCES: u64 = 10;

pub fn profile_sequence(percent: u8, count: u64) -> Vec<Reliability> {
    let schedule = a_profile_schedule(percent);
    (0..count)
        .map(|sequence| schedule.reliability(sequence))
        .collect()
}

pub fn profile_at_boundaries(percent: u8) -> [Reliability; 4] {
    let schedule = a_profile_schedule(percent);
    [0, 99, 100, u64::MAX].map(|sequence| schedule.reliability(sequence))
}

pub fn a_profile_tracker(percent: u8) -> SequenceTracker {
    let schedule = a_profile_schedule(percent);
    SequenceTracker::new(2, 2, TOPIC, schedule.profile(), PLANNED_SEQUENCES)
}

pub fn a_live_profile_config(percent: u8) -> Config {
    let mut config = a_config();
    config.unreliable_percent = percent;
    config.rate_per_publisher = 20;
    config.churn_clients = 1;
    config.churn_interval = Duration::from_millis(50);
    config.drain_timeout = Duration::from_secs(1);
    config
}

fn a_profile_schedule(percent: u8) -> Schedule {
    let mut config = a_config();
    config.unreliable_percent = percent;
    Schedule::new(&config, Instant::now())
}

pub fn a_partially_lost_datagram_run() -> (Config, RunResult) {
    let mut config = a_config();
    config.unreliable_percent = 100;
    config.rate_per_publisher = 5;
    let mut result = a_completed_run();
    let publisher = &mut result.publishers[0];
    publisher.attempted = 5;
    publisher.attempted_measured = 5;
    publisher.accepted = 0;
    publisher.accepted_measured = 0;
    publisher.unreliable_attempted = 5;
    publisher.unreliable_attempted_measured = 5;
    publisher.unreliable_submitted = 5;
    publisher.unreliable_submitted_measured = 5;
    publisher.publish_ack_latency = LatencyHistogram::default();
    result.subscribers[0].reliable = DeliveryMeasurements::default();
    result.subscribers[0].unreliable = measured_deliveries(3);
    (config, result)
}

pub fn a_mixed_run_missing_a_reliable_delivery() -> (Config, RunResult) {
    let (mut config, mut result) = a_partially_lost_datagram_run();
    config.unreliable_percent = 80;
    let publisher = &mut result.publishers[0];
    publisher.accepted = 1;
    publisher.accepted_measured = 1;
    publisher.unreliable_attempted = 4;
    publisher.unreliable_attempted_measured = 4;
    publisher.unreliable_submitted = 4;
    publisher.unreliable_submitted_measured = 4;
    (config, result)
}

pub fn reported_udp_cost(percent: u8) -> (String, String) {
    let (config, result) = a_datagram_run_with_traffic(percent);
    let output = Report::new(&config, 5, result).render_csv(&config);
    (
        csv_field(&output, "bandwidth_verified_deliveries").into(),
        csv_field(&output, "server_udp_payload_bytes_per_verified_delivery").into(),
    )
}

fn csv_field<'a>(output: &'a str, name: &str) -> &'a str {
    let mut lines = output.lines();
    let header = lines.next().unwrap();
    let row = lines.next().unwrap();
    header
        .split(',')
        .zip(row.split(','))
        .find_map(|(field, value)| (field == name).then_some(value))
        .unwrap()
}

fn a_datagram_run_with_traffic(percent: u8) -> (Config, RunResult) {
    let (config, mut result) = if percent == 100 {
        a_partially_lost_datagram_run()
    } else {
        let (config, mut result) = a_mixed_run_missing_a_reliable_delivery();
        result.subscribers[0].reliable = measured_deliveries(1);
        (config, result)
    };
    result.traffic = a_terminal_exchange().1.traffic;
    (config, result)
}

fn measured_deliveries(count: u64) -> DeliveryMeasurements {
    let mut send_latency = LatencyHistogram::default();
    let mut scheduled_latency = LatencyHistogram::default();
    for _ in 0..count {
        send_latency.record(Duration::from_millis(1));
        scheduled_latency.record(Duration::from_millis(2));
    }
    DeliveryMeasurements {
        received: vec![count],
        measured_deliveries: count,
        window_deliveries: count,
        window_arrivals: count,
        send_latency,
        scheduled_latency,
    }
}
