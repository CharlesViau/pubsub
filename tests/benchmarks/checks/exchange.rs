use crate::{
    config::Config,
    report::Report,
    workload::{self, SlowResult},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_harness_verifies_delivery_and_isolates_a_blocked_subscriber() {
    let config = Config::try_parse_from([
        "quic_load",
        "--publishers",
        "1",
        "--topics",
        "1",
        "--subscribers-per-topic",
        "1",
        "--slow-subscribers",
        "1",
        "--rate",
        "20",
        "--duration-secs",
        "1",
        "--warmup-secs",
        "1",
        "--drain-timeout-secs",
        "1",
        "--mailbox-capacity",
        "4",
    ])
    .unwrap();
    let (planned, result) = workload::run(&config).await.unwrap();
    let resynchronized = matches!(
        result.slow_subscribers.as_slice(),
        [SlowResult::ResynchronizationRequired]
    );
    let publisher = &result.publishers[0];
    let publisher_timing_counts = (
        publisher.publish_ack_latency.count(),
        publisher.schedule_lateness.count(),
    );
    let measured_publications = (publisher.accepted_measured, publisher.attempted_measured);
    let warmup_was_published = publisher.accepted > publisher.accepted_measured;
    let report = Report::new(&config, planned, result);
    report.write_csv(&config);
    assert!(report.succeeded() && resynchronized && warmup_was_published);
    assert_eq!(publisher_timing_counts, measured_publications);
}
