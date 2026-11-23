#[path = "fixtures/unreliable.rs"]
pub(crate) mod fixtures;

use crate::configuration::fixtures as configuration;
use crate::report::Report;
use communication::Reliability::{Reliable, Unreliable};
use configuration::benchmark_arguments;
use fixtures::*;

#[test]
fn the_default_profile_remains_entirely_reliable() {
    let config = benchmark_arguments().parse().unwrap();

    assert_eq!(config.unreliable_percent, 0);
}

#[test]
fn mixed_and_entirely_unreliable_profiles_are_accepted() {
    let percentages = [80, 100].map(|percent| {
        benchmark_arguments()
            .with_option("--unreliable-percent", percent)
            .parse()
            .unwrap()
            .unreliable_percent
    });

    assert_eq!(percentages, [80, 100]);
}

#[test]
fn percentages_above_one_hundred_are_rejected() {
    let result = benchmark_arguments()
        .with_option("--unreliable-percent", 101)
        .parse();

    assert!(result.is_err());
}

#[test]
fn a_blocked_stream_subscriber_requires_an_entirely_reliable_profile() {
    let result = benchmark_arguments()
        .with_option("--unreliable-percent", 80)
        .with_option("--slow-subscribers", 1)
        .parse();

    assert!(
        matches!(result, Err(error) if error.to_string().contains("slow-subscribers requires --unreliable-percent 0"))
    );
}

#[test]
fn the_unreliable_duplicate_tracking_budget_is_bounded() {
    let result = benchmark_arguments()
        .with_option("--unreliable-percent", 100)
        .with_option("--rate", configuration::MAXIMUM_RATE)
        .parse();

    assert!(matches!(result, Err(error) if error.to_string().contains("unreliable tracking")));
}

#[test]
fn the_reliable_profile_does_not_require_unreliable_duplicate_storage() {
    let result = benchmark_arguments()
        .with_option("--rate", configuration::MAXIMUM_RATE)
        .parse();

    assert!(result.is_ok());
}

#[test]
fn sparse_topic_trackers_are_included_in_the_unreliable_memory_budget() {
    let result = benchmark_arguments()
        .with_option("--unreliable-percent", 100)
        .with_option("--publishers", SPARSE_TOPICS)
        .with_option("--topics", SPARSE_TOPICS)
        .with_option("--subscribers-per-topic", 1)
        .with_option("--rate", 1)
        .with_option("--duration-secs", 1)
        .with_option("--warmup-secs", 0)
        .parse();

    assert!(matches!(result, Err(error) if error.to_string().contains("unreliable tracking")));
}

#[test]
fn an_eighty_percent_profile_spreads_reliable_publications_evenly() {
    let modes = profile_sequence(80, 10);

    assert_eq!(
        modes,
        [
            Reliable, Unreliable, Unreliable, Unreliable, Unreliable, Reliable, Unreliable,
            Unreliable, Unreliable, Unreliable
        ]
    );
}

#[test]
fn pure_profiles_keep_their_mode_at_sequence_boundaries() {
    let modes = [0, 100].map(profile_at_boundaries);

    assert_eq!(modes, [[Reliable; 4], [Unreliable; 4]]);
}

#[test]
fn unreliable_delivery_allows_gaps_and_reordering() {
    let mut tracker = a_profile_tracker(100);
    let outcomes = [4, 1, 3].map(|sequence| tracker.observe(0, sequence, TOPIC, Unreliable));

    assert_eq!(
        (outcomes, tracker.unreliable_received()),
        ([Ok(()), Ok(()), Ok(())], &[3, 0][..])
    );
}

#[test]
fn an_out_of_order_unreliable_duplicate_is_rejected() {
    let mut tracker = a_profile_tracker(100);
    tracker.observe(0, 4, TOPIC, Unreliable).unwrap();
    tracker.observe(0, 1, TOPIC, Unreliable).unwrap();

    let duplicate = tracker.observe(0, 4, TOPIC, Unreliable);

    assert_eq!(
        (duplicate.is_err(), tracker.unreliable_received()),
        (true, &[2, 0][..])
    );
}

#[test]
fn reliable_order_does_not_require_lost_unreliable_sequences() {
    let mut tracker = a_profile_tracker(80);
    let outcomes = [(0, Reliable), (2, Unreliable), (5, Reliable)]
        .map(|(sequence, reliability)| tracker.observe(0, sequence, TOPIC, reliability));

    assert_eq!(
        (outcomes, tracker.received(), tracker.unreliable_received()),
        ([Ok(()), Ok(()), Ok(())], &[2, 0][..], &[1, 0][..])
    );
}

#[test]
fn a_gap_in_the_reliable_subsequence_is_still_rejected() {
    let mut tracker = a_profile_tracker(80);

    let gap = tracker.observe(0, 5, TOPIC, Reliable);

    assert!(gap.is_err());
}

#[test]
fn a_delivery_cannot_change_its_planned_reliability() {
    let mut tracker = a_profile_tracker(80);

    let changed = tracker.observe(0, 1, TOPIC, Reliable);

    assert!(changed.is_err());
}

#[test]
fn an_unreliable_sequence_outside_the_plan_is_rejected_before_tracking_it() {
    let mut tracker = a_profile_tracker(100);

    let outside = tracker.observe(0, u64::MAX, TOPIC, Unreliable);

    assert!(outside.is_err());
}

#[test]
fn unreliable_deliveries_still_require_a_known_publisher_on_the_subscribed_topic() {
    let outcomes =
        [1, 2].map(|publisher| a_profile_tracker(100).observe(publisher, 0, TOPIC, Unreliable));

    assert!(outcomes.iter().all(Result::is_err));
}

#[test]
fn local_datagram_submissions_and_losses_are_reported_without_acknowledgements() {
    let (config, result) = a_partially_lost_datagram_run();
    let report = Report::new(&config, 5, result);

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Result: COMPLETED_WITH_LOSS")
            && output.contains(
                "Unreliable publications (local submission, no ACK): attempted=5 submitted=5"
            )
            && output
                .contains("Unreliable deliveries: offered=5 verified=3 not-observed=2 excess=0")
            && output.contains("Publish ACK latency (histogram upper bounds, ms): samples=0")
            && output.contains(
                "Unreliable send-to-receive latency (histogram upper bounds, ms): samples=3"
            )
    );
}

#[test]
fn missing_reliable_deliveries_still_fail_a_mixed_run() {
    let (config, result) = a_mixed_run_missing_a_reliable_delivery();

    let report = Report::new(&config, 5, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn excess_unreliable_deliveries_are_not_hidden_as_allowed_loss() {
    let (config, mut result) = a_partially_lost_datagram_run();
    result.subscribers[0].unreliable.received[0] = 6;

    let report = Report::new(&config, 5, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn losing_every_datagram_is_not_reported_as_a_passed_delivery_test() {
    let (config, mut result) = a_partially_lost_datagram_run();
    result.subscribers[0].unreliable = Default::default();
    let report = Report::new(&config, 5, result);

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Result: COMPLETED_WITH_LOSS")
            && output
                .contains("Unreliable deliveries: offered=5 verified=0 not-observed=5 excess=0")
    );
}

#[test]
fn a_failed_local_datagram_submission_is_not_counted_as_allowed_delivery_loss() {
    let (config, mut result) = a_partially_lost_datagram_run();
    result.publishers[0].unreliable_submitted -= 1;

    let report = Report::new(&config, 5, result);

    assert_eq!(report.status(), "failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_mixed_harness_counts_only_reliable_replies_as_acknowledgements() {
    let config = a_live_profile_config(80);
    let (planned, result) = crate::workload::run(&config).await.unwrap();
    let publisher = &result.publishers[0];
    let observed = (
        publisher.accepted,
        publisher.unreliable_submitted,
        publisher.publish_ack_latency.count(),
    );
    let report = Report::new(&config, planned, result);

    assert_eq!((observed, report.succeeded()), ((4, 16, 4), true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_unreliable_harness_submits_and_receives_without_ack_samples() {
    let config = a_live_profile_config(100);
    let (planned, result) = crate::workload::run(&config).await.unwrap();
    let publisher = &result.publishers[0];
    let observed = (
        publisher.accepted,
        publisher.unreliable_submitted,
        publisher.publish_ack_latency.count(),
    );
    let received = result
        .subscribers
        .iter()
        .flat_map(|subscriber| &subscriber.unreliable.received)
        .sum::<u64>();
    let report = Report::new(&config, planned, result);

    assert_eq!(
        (observed, received > 0, report.succeeded()),
        ((0, 20, 0), true, true)
    );
}
