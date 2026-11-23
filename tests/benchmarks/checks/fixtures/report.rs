use crate::workload::subscriber::DeliveryMeasurements;
use crate::{
    config::Config,
    measurement::LatencyHistogram,
    workload::{ChurnResult, PublisherResult, RunResult, SubscriberResult},
};
use communication::TopicId;
use std::time::Duration;

pub fn a_config() -> Config {
    Config::try_parse_from([
        "quic_load",
        "--publishers",
        "1",
        "--topics",
        "1",
        "--subscribers-per-topic",
        "1",
        "--duration-secs",
        "1",
        "--warmup-secs",
        "0",
        "--rate",
        "1",
    ])
    .unwrap()
}

pub fn a_two_topic_config() -> Config {
    Config::try_parse_from([
        "quic_load",
        "--publishers",
        "2",
        "--topics",
        "2",
        "--subscribers-per-topic",
        "1",
        "--duration-secs",
        "1",
        "--warmup-secs",
        "0",
        "--rate",
        "1",
    ])
    .unwrap()
}

pub fn a_config_with_a_slow_subscriber() -> Config {
    Config::try_parse_from([
        "quic_load",
        "--publishers",
        "1",
        "--topics",
        "1",
        "--subscribers-per-topic",
        "1",
        "--duration-secs",
        "1",
        "--warmup-secs",
        "0",
        "--rate",
        "1",
        "--slow-subscribers",
        "1",
    ])
    .unwrap()
}

pub fn a_three_publisher_two_topic_config() -> Config {
    let mut config = a_two_topic_config();
    config.publishers = 3;
    config
}

pub fn a_completed_run() -> RunResult {
    RunResult {
        traffic: None,
        publishers: vec![a_publisher(0)],
        subscribers: vec![a_subscriber(TopicId(1), vec![1])],
        slow_subscribers: vec![],
        churn: vec![],
        cleanup_errors: vec![],
    }
}

pub fn a_completed_two_topic_run() -> RunResult {
    RunResult {
        traffic: None,
        publishers: vec![a_publisher(0), a_publisher(1)],
        subscribers: vec![
            a_subscriber(TopicId(1), vec![1, 0]),
            a_subscriber(TopicId(2), vec![0, 1]),
        ],
        slow_subscribers: vec![],
        churn: vec![],
        cleanup_errors: vec![],
    }
}

pub fn a_completed_three_publisher_run() -> RunResult {
    RunResult {
        publishers: vec![a_publisher(0), a_publisher(1), a_publisher(2)],
        subscribers: vec![
            a_subscriber(TopicId(1), vec![1, 0, 1]),
            a_subscriber(TopicId(2), vec![0, 1, 0]),
        ],
        ..RunResult::default()
    }
}

pub fn a_subscriber(topic: TopicId, received: Vec<u64>) -> SubscriberResult {
    let deliveries = received.iter().sum();
    let send_latency = a_latency_histogram(deliveries, Duration::from_millis(1));
    let scheduled_latency = a_latency_histogram(deliveries, Duration::from_millis(2));
    SubscriberResult {
        topic,
        reliable: DeliveryMeasurements {
            received,
            measured_deliveries: deliveries,
            window_deliveries: deliveries,
            window_arrivals: deliveries,
            send_latency,
            scheduled_latency,
        },
        unreliable: DeliveryMeasurements::default(),
        failure: None,
    }
}

fn a_publisher(id: usize) -> PublisherResult {
    PublisherResult {
        id,
        attempted: 1,
        accepted: 1,
        attempted_measured: 1,
        accepted_measured: 1,
        unreliable_attempted: 0,
        unreliable_attempted_measured: 0,
        unreliable_submitted: 0,
        unreliable_submitted_measured: 0,
        publish_ack_latency: a_latency_histogram(1, Duration::from_millis(1)),
        schedule_lateness: a_latency_histogram(1, Duration::ZERO),
        failure: None,
    }
}

pub fn a_config_with_churn(workers: usize) -> Config {
    let mut config = a_config();
    config.churn_clients = workers;
    config
}

pub fn a_completed_churn(id: usize) -> ChurnResult {
    let mut latency = LatencyHistogram::default();
    latency.record(Duration::from_millis(1));
    latency.record(Duration::from_millis(2));
    ChurnResult {
        id,
        started: 2,
        completed: 2,
        stopped_at_end: 0,
        received: 2,
        latency,
        failure: None,
    }
}

pub fn a_run_with_churn(churn: Vec<ChurnResult>) -> RunResult {
    RunResult {
        churn,
        ..a_completed_run()
    }
}

pub fn an_idle_churn_worker() -> ChurnResult {
    ChurnResult {
        id: 0,
        started: 0,
        completed: 0,
        stopped_at_end: 0,
        received: 0,
        latency: LatencyHistogram::default(),
        failure: None,
    }
}

pub fn a_terminal_exchange() -> (Config, RunResult) {
    let mut config = a_config_with_churn(1);
    config.isolated_server = true;
    config.duration = Duration::from_secs(2);
    config.warmup = Duration::from_secs(1);
    config.rate_per_publisher = 2;
    config.payload_bytes = 256;
    let mut result = a_run_with_churn(vec![a_completed_churn(0)]);
    result.publishers[0].attempted = 6;
    result.publishers[0].accepted = 6;
    result.publishers[0].attempted_measured = 4;
    result.publishers[0].accepted_measured = 4;
    result.publishers[0].publish_ack_latency = a_latency_histogram(4, Duration::from_millis(1));
    result.publishers[0].schedule_lateness = a_latency_histogram(4, Duration::from_millis(2));
    result.subscribers[0] = a_subscriber(TopicId(1), vec![6]);
    result.subscribers[0].reliable.measured_deliveries = 4;
    result.subscribers[0].reliable.window_deliveries = 3;
    result.subscribers[0].reliable.window_arrivals = 5;
    result.subscribers[0].reliable.send_latency = a_latency_histogram(4, Duration::from_millis(1));
    result.subscribers[0].reliable.scheduled_latency =
        a_latency_histogram(4, Duration::from_millis(2));
    result.traffic = Some(crate::traffic::TrafficMeasurement {
        setup: relay::QuicTrafficSnapshot {
            udp_bytes_sent: 100,
            udp_datagrams_sent: 2,
            connections: 2,
        },
        udp_bytes_sent: 3_000,
        udp_datagrams_sent: 30,
        elapsed: Duration::from_secs(6),
    });
    (config, result)
}

pub fn a_two_publisher_run_with_distinct_timings() -> RunResult {
    let mut result = a_completed_two_topic_run();
    result.publishers[0].publish_ack_latency = a_latency_histogram(1, Duration::from_millis(1));
    result.publishers[1].publish_ack_latency = a_latency_histogram(1, Duration::from_millis(4));
    result.publishers[0].schedule_lateness = a_latency_histogram(1, Duration::from_millis(2));
    result.publishers[1].schedule_lateness = a_latency_histogram(1, Duration::from_millis(8));
    result
}

pub fn an_exchange_with_only_warmup_publications() -> (Config, RunResult) {
    let mut config = a_config();
    config.warmup = Duration::from_secs(1);
    let mut result = a_completed_run();
    result.publishers[0].attempted_measured = 0;
    result.publishers[0].accepted_measured = 0;
    result.publishers[0].publish_ack_latency = LatencyHistogram::default();
    result.publishers[0].schedule_lateness = LatencyHistogram::default();
    result.subscribers[0].reliable.measured_deliveries = 0;
    result.subscribers[0].reliable.window_deliveries = 0;
    result.subscribers[0].reliable.window_arrivals = 0;
    result.subscribers[0].reliable.send_latency = LatencyHistogram::default();
    result.subscribers[0].reliable.scheduled_latency = LatencyHistogram::default();
    (config, result)
}

fn a_latency_histogram(samples: u64, latency: Duration) -> LatencyHistogram {
    let mut histogram = LatencyHistogram::default();
    for _ in 0..samples {
        histogram.record(latency);
    }
    histogram
}
