#[path = "fixtures/configuration.rs"]
pub(crate) mod fixtures;

use crate::payload::HEADER_BYTES;
use clap::error::ErrorKind;
use fixtures::*;
use std::time::Duration;

#[test]
fn defaults_form_a_populated_workload_with_capacity_for_every_connection() {
    let config = benchmark_arguments().parse().unwrap();

    assert_eq!(config.healthy_subscribers(), DEFAULT_HEALTHY_SUBSCRIBERS);
    assert_eq!(config.total_connections(), DEFAULT_TOTAL_CONNECTIONS);
    assert_eq!(config.connection_budget(), DEFAULT_TOTAL_CONNECTIONS);
}

#[test]
fn terminal_output_and_churn_are_disabled_by_default() {
    let config = benchmark_arguments().parse().unwrap();

    assert_eq!(
        (config.terminal, config.churn_clients, config.churn_interval),
        (false, 0, DEFAULT_CHURN_INTERVAL)
    );
}

#[test]
fn churn_reserves_closing_and_replacement_connections_without_changing_the_initial_cohort() {
    let config = benchmark_arguments()
        .with_flag("--terminal")
        .with_option("--churn-clients", CHURN_CLIENTS)
        .with_option("--churn-interval-ms", CUSTOM_CHURN_INTERVAL_MILLIS)
        .parse()
        .unwrap();

    assert_eq!(
        (
            config.terminal,
            config.churn_clients,
            config.churn_interval,
            config.total_connections(),
            config.connection_budget(),
        ),
        (
            true,
            CHURN_CLIENTS,
            Duration::from_millis(CUSTOM_CHURN_INTERVAL_MILLIS),
            DEFAULT_TOTAL_CONNECTIONS,
            CHURN_CONNECTION_BUDGET,
        )
    );
}

#[test]
fn churn_connections_cannot_overflow_the_connection_budget() {
    for (operation, clients) in overflowing_churn_counts() {
        let result = benchmark_arguments()
            .with_option("--churn-clients", clients)
            .parse();

        assert!(
            matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation
                && error.to_string().contains("connection budget")),
            "{operation} must reject an overflowing connection budget"
        );
    }
}

#[test]
fn churn_intervals_must_fit_the_benchmark_timestamp_range() {
    let result = benchmark_arguments()
        .with_option("--churn-interval-ms", u64::MAX)
        .parse();

    assert!(
        matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation
        && error.to_string().contains("churn interval"))
    );
}

#[test]
fn the_custom_harness_accepts_the_flag_passed_by_cargo_bench() {
    let config = benchmark_arguments().with_cargo_bench_flag().parse();

    assert!(config.is_ok());
}

#[test]
fn explicit_workload_sizes_include_slow_subscribers_in_the_connection_budget() {
    let config = benchmark_arguments()
        .with_option("--publishers", 6)
        .with_option("--topics", 3)
        .with_option("--subscribers-per-topic", 2)
        .with_option("--slow-subscribers", 4)
        .with_option("--payload-bytes", 1024)
        .parse()
        .unwrap();

    assert_eq!(
        [
            config.publishers,
            config.topics,
            config.subscribers_per_topic,
            config.slow_subscribers
        ],
        [6, 3, 2, 4]
    );
    assert_eq!(config.payload_bytes, 1024);
    assert_eq!(config.healthy_subscribers(), 6);
    assert_eq!(config.total_connections(), 16);
}

#[test]
fn pacing_and_phase_options_preserve_the_requested_values() {
    let config = benchmark_arguments()
        .with_option("--rate", 17)
        .with_option("--burst", 5)
        .with_option("--duration-secs", 3)
        .with_option("--warmup-secs", 0)
        .with_option("--drain-timeout-secs", 2)
        .parse()
        .unwrap();

    assert_eq!((config.rate_per_publisher, config.burst), (17, 5));
    assert_eq!(config.duration, Duration::from_secs(3));
    assert_eq!(config.warmup, Duration::ZERO);
    assert_eq!(config.drain_timeout, Duration::from_secs(2));
}

#[test]
fn runtime_and_queue_limits_are_configured_independently() {
    let config = benchmark_arguments()
        .with_option("--workers", 3)
        .with_option("--command-capacity", 11)
        .with_option("--mailbox-capacity", 13)
        .parse()
        .unwrap();

    assert_eq!(config.workers.get(), 3);
    assert_eq!(config.command_capacity.get(), 11);
    assert_eq!(config.mailbox_capacity.get(), 13);
}

#[test]
fn zero_is_rejected_for_required_counts_rates_and_timeouts() {
    for option in positive_options() {
        let result = benchmark_arguments()
            .with_flag("--isolated-server")
            .with_option(option, 0)
            .parse();

        assert!(
            matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation),
            "{option} must reject zero as an invalid value"
        );
    }
}

#[test]
fn every_topic_requires_at_least_one_publisher() {
    let result = benchmark_arguments().with_option("--topics", 5).parse();

    assert!(result.is_err());
}

#[test]
fn topic_counts_cannot_exceed_the_wire_topic_id_range() {
    let too_many_topics = u64::from(u32::MAX) + 1;

    let result = benchmark_arguments()
        .with_option("--topics", too_many_topics)
        .with_option("--publishers", too_many_topics)
        .parse();

    assert!(result.is_err());
}

#[test]
fn payload_limits_allow_the_header_and_the_documented_maximum() {
    for payload_bytes in [HEADER_BYTES, MAXIMUM_PAYLOAD_BYTES] {
        let result = benchmark_arguments()
            .with_option("--payload-bytes", payload_bytes)
            .parse();

        assert!(result.is_ok());
    }
}

#[test]
fn payloads_outside_the_supported_limits_are_rejected() {
    for payload_bytes in [HEADER_BYTES - 1, MAXIMUM_PAYLOAD_BYTES + 1] {
        let result = benchmark_arguments()
            .with_option("--payload-bytes", payload_bytes)
            .parse();

        assert!(result.is_err());
    }
}

#[test]
fn rates_faster_than_nanosecond_resolution_are_rejected() {
    let result = benchmark_arguments()
        .with_option("--rate", MAXIMUM_RATE + 1)
        .parse();

    assert!(result.is_err());
}

#[test]
fn subscriber_multiplication_cannot_overflow_the_connection_budget() {
    let result = benchmark_arguments()
        .with_option("--subscribers-per-topic", usize::MAX)
        .parse();

    assert!(result.is_err());
}

#[test]
fn adding_slow_subscribers_cannot_overflow_the_connection_budget() {
    let result = benchmark_arguments()
        .with_option("--slow-subscribers", usize::MAX)
        .parse();

    assert!(result.is_err());
}

#[test]
fn all_phases_must_fit_the_payload_timestamp_range() {
    let result = benchmark_arguments()
        .with_option("--duration-secs", u64::MAX)
        .parse();

    assert!(result.is_err());
}

#[test]
fn planned_publications_cannot_overflow_the_report_counter() {
    let result = benchmark_arguments()
        .with_option("--publishers", usize::MAX / 2)
        .with_option("--rate", MAXIMUM_RATE)
        .parse();

    assert!(result.is_err());
}

#[test]
fn warmup_and_measurement_publications_must_fit_the_same_counter() {
    let result = benchmark_arguments()
        .with_option("--publishers", 2)
        .with_option("--rate", MAXIMUM_RATE)
        .with_option("--warmup-secs", LARGE_PHASE_SECONDS)
        .with_option("--duration-secs", LARGE_PHASE_SECONDS)
        .parse();

    assert!(matches!(result, Err(error) if error.to_string().contains("publication count")));
}

#[test]
fn expected_deliveries_must_fit_the_report_counter_after_fanout() {
    let result = benchmark_arguments()
        .with_option("--rate", MAXIMUM_RATE)
        .with_option("--subscribers-per-topic", usize::MAX / 4)
        .parse();

    assert!(matches!(result, Err(error) if error.to_string().contains("delivery count")));
}

#[test]
fn bursts_that_leave_no_publications_in_the_measured_phase_are_rejected() {
    let result = benchmark_arguments().with_option("--burst", 2000).parse();

    assert!(matches!(result, Err(error) if error.to_string().contains("measured publications")));
}

#[test]
fn the_default_server_shares_the_harness_runtime() {
    let config = benchmark_arguments().parse().unwrap();

    assert!(!config.isolated_server);
    assert_eq!(config.server_workers, config.workers);
    assert_eq!(config.delivery_batch_size.get(), 16);
}

#[test]
fn an_isolated_server_can_use_a_separate_worker_budget() {
    let config = benchmark_arguments()
        .with_flag("--isolated-server")
        .with_option("--workers", 3)
        .with_option("--server-workers", 2)
        .with_option("--delivery-batch-size", 8)
        .parse()
        .unwrap();

    assert!(config.isolated_server);
    assert_eq!(config.workers.get(), 3);
    assert_eq!(config.server_workers.get(), 2);
    assert_eq!(config.delivery_batch_size.get(), 8);
}

#[test]
fn an_isolated_server_inherits_the_worker_budget_unless_overridden() {
    let config = benchmark_arguments()
        .with_flag("--isolated-server")
        .with_option("--workers", 3)
        .parse()
        .unwrap();

    assert_eq!(config.server_workers, config.workers);
}

#[test]
fn a_separate_server_worker_budget_requires_an_isolated_server() {
    let result = benchmark_arguments()
        .with_option("--server-workers", 2)
        .parse();

    assert!(result.is_err());
}
