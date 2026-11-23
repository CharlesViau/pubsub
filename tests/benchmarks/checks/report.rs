#[path = "fixtures/report.rs"]
pub(crate) mod fixtures;

use crate::report::Report;
use fixtures::*;

#[test]
fn a_complete_exchange_passes() {
    let report = Report::new(&a_config(), 1, a_completed_run());
    assert_eq!(report.status(), "passed");
}

#[test]
fn three_publishers_can_complete_an_exchange_across_two_topics() {
    let report = Report::new(
        &a_three_publisher_two_topic_config(),
        1,
        a_completed_three_publisher_run(),
    );

    assert_eq!(report.status(), "passed");
}

#[test]
fn swapped_publishers_fail_even_when_delivery_totals_are_unchanged() {
    let mut result = a_completed_three_publisher_run();
    result.subscribers[0].reliable.received = vec![1, 1, 0];
    result.subscribers[1].reliable.received = vec![0, 0, 1];

    let report = Report::new(&a_three_publisher_two_topic_config(), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn a_send_target_deficit_is_distinct_from_delivery_failure() {
    let report = Report::new(&a_config(), 2, a_completed_run());
    assert_eq!(report.status(), "target_missed");
}

#[test]
fn an_accepted_but_missing_delivery_fails() {
    let mut result = a_completed_run();
    result.subscribers[0].reliable.received[0] = 0;
    let report = Report::new(&a_config(), 1, result);
    assert!(!report.succeeded());
}

#[test]
fn an_unconfirmed_publication_fails_without_another_participant_or_delivery_error() {
    let attempted_publications = 2;
    let mut config = a_config();
    config.rate_per_publisher = attempted_publications;
    let mut result = a_completed_run();
    result.publishers[0].attempted = attempted_publications;
    result.publishers[0].attempted_measured = attempted_publications;

    let report = Report::new(&config, attempted_publications, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn a_healthy_subscriber_failure_fails_the_run() {
    let mut result = a_completed_run();
    result.subscribers[0].failure = Some("Resynchronization required".into());
    let report = Report::new(&a_config(), 1, result);
    assert_eq!(report.status(), "failed");
}

#[test]
fn duplicated_subscribers_on_one_topic_cannot_replace_another_topic() {
    let mut result = a_completed_two_topic_run();
    result.subscribers[1] = a_subscriber(communication::TopicId(1), vec![1, 0]);

    let report = Report::new(&a_two_topic_config(), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn every_configured_slow_subscriber_must_produce_an_outcome() {
    let config = a_config_with_a_slow_subscriber();

    let report = Report::new(&config, 1, a_completed_run());

    assert_eq!(report.status(), "failed");
}

#[test]
fn duplicated_publisher_results_cannot_replace_another_publisher() {
    let mut result = a_completed_two_topic_run();
    result.publishers[1].id = 0;

    let report = Report::new(&a_two_topic_config(), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn a_publisher_outside_the_configured_identifier_range_fails() {
    let mut result = a_completed_run();
    result.publishers[0].id = 1;
    result.subscribers[0].reliable.received = vec![0, 1];

    let report = Report::new(&a_config(), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn terminal_output_distinguishes_measured_deliveries_from_drained_deliveries_and_churn() {
    let (config, result) = a_terminal_exchange();
    let report = Report::new(&config, 4, result);

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Result: PASSED")
            && output.contains("isolated benchmark relay role")
            && output.contains("mTLS SERVICE clients")
            && output.contains("planned=4 attempted=4 accepted=4 unsent=0")
            && output.contains("expected=6 verified=6 missing=0 excess=0")
            && output.contains("within-window=3 after-window=1")
            && output.contains("started=2 completed=2 verified-deliveries=2 stopped-at-end=0")
            && output.contains("Send-to-receive latency (histogram upper bounds, ms): samples=4")
            && output.contains("stable captured cohort; excludes churn connections")
            && output.contains("prestart + warmup + measurement + drain")
            && output.contains("3000 bytes; 30 datagrams; 6.000 s; 0.004 Mbit/s")
    );
}

#[test]
fn terminal_output_counts_warmup_backlog_in_arrival_throughput_without_changing_the_scheduled_cohort()
 {
    let (config, result) = a_terminal_exchange();
    let report = Report::new(&config, 4, result);

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Actual measurement-window arrivals: 5; 2.500 deliveries/s; payload 0.005 Mbit/s")
            && output.contains("Scheduled-cohort within-window delivery rate: 1.500 deliveries/s; payload 0.003 Mbit/s")
            && output.contains("Latency scope: publications scheduled during measurement, including drain arrivals; send/receive timestamps are client-side")
            && output.contains("Scheduled-to-receive (includes load-generator backlog)")
    );
}

#[test]
fn terminal_output_keeps_a_missed_send_target_distinct_from_delivery_failure() {
    let config = a_config();
    let report = Report::new(&config, 2, a_completed_run());

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Result: TARGET_MISSED")
            && output.contains("planned=2 attempted=1 accepted=1 unsent=1")
            && output.contains("expected=1 verified=1 missing=0 excess=0")
    );
}

#[test]
fn publisher_ack_latency_and_schedule_lateness_are_aggregated_independently() {
    let config = a_two_topic_config();
    let report = Report::new(&config, 1, a_two_publisher_run_with_distinct_timings());

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Publish ACK latency (histogram upper bounds, ms): samples=2; p50=1.008; p95=4.031; p99=4.031")
            && output.contains("Sender schedule lateness (histogram upper bounds, ms): samples=2; p50=2.016; p95=8.061; p99=8.061")
            && output.contains("Publisher timing scope: publications scheduled during measurement; ACK latency includes reliable successful replies after the window; schedule lateness includes all attempted sends")
    );
}

#[test]
fn publisher_timings_without_measured_samples_are_reported_as_unavailable() {
    let (config, result) = an_exchange_with_only_warmup_publications();
    let report = Report::new(&config, 1, result);

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Publish ACK latency (histogram upper bounds, ms): samples=0; p50=NA; p95=NA; p99=NA")
            && output.contains("Sender schedule lateness (histogram upper bounds, ms): samples=0; p50=NA; p95=NA; p99=NA")
    );
}

#[test]
fn every_configured_churn_worker_must_produce_an_outcome() {
    let report = Report::new(&a_config_with_churn(1), 1, a_completed_run());

    assert_eq!(report.status(), "failed");
}

#[test]
fn duplicated_churn_outcomes_cannot_replace_another_worker() {
    let result = a_run_with_churn(vec![a_completed_churn(0), a_completed_churn(0)]);

    let report = Report::new(&a_config_with_churn(2), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn a_churn_worker_outside_the_configured_identifier_range_fails() {
    let result = a_run_with_churn(vec![a_completed_churn(1)]);

    let report = Report::new(&a_config_with_churn(1), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn a_churn_worker_without_a_completed_cycle_cannot_pass() {
    let result = a_run_with_churn(vec![an_idle_churn_worker()]);

    let report = Report::new(&a_config_with_churn(1), 1, result);

    assert_eq!(report.status(), "failed");
}

#[test]
fn an_incomplete_churn_cycle_fails_without_an_explicit_worker_error() {
    let mut churn = a_completed_churn(0);
    churn.started += 1;

    let report = Report::new(&a_config_with_churn(1), 1, a_run_with_churn(vec![churn]));

    assert_eq!(report.status(), "failed");
}

#[test]
fn terminal_output_identifies_the_failed_churn_stage() {
    let config = a_config_with_churn(1);
    let mut churn = a_completed_churn(0);
    churn.failure = Some("unsubscribe: request timed out".into());
    let report = Report::new(&config, 1, a_run_with_churn(vec![churn]));

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Result: FAILED")
            && output.contains("Churn worker 0: unsubscribe: request timed out")
    );
}

#[test]
fn a_cleanly_closed_cycle_at_the_measurement_cutoff_is_reported_separately() {
    let config = a_config_with_churn(1);
    let mut churn = a_completed_churn(0);
    churn.started += 1;
    churn.stopped_at_end = 1;
    let report = Report::new(&config, 1, a_run_with_churn(vec![churn]));

    let output = report.render_terminal(&config);

    assert!(
        output.contains("Result: PASSED")
            && output.contains(
                "started=3 completed=2 verified-deliveries=2 stopped-at-end=1 failed-workers=0"
            )
    );
}

#[test]
fn multiple_incomplete_cycles_cannot_be_hidden_as_measurement_cutoffs() {
    let mut churn = a_completed_churn(0);
    churn.started += 2;
    churn.stopped_at_end = 2;

    let report = Report::new(&a_config_with_churn(1), 1, a_run_with_churn(vec![churn]));

    assert_eq!(report.status(), "failed");
}

#[test]
fn a_completed_churn_cycle_requires_its_verified_delivery() {
    let mut churn = a_completed_churn(0);
    churn.received -= 1;

    let report = Report::new(&a_config_with_churn(1), 1, a_run_with_churn(vec![churn]));

    assert_eq!(report.status(), "failed");
}
