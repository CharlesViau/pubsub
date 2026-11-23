use super::Report;
use crate::config::Config;
use crate::measurement::LatencyHistogram;

type Field = (&'static str, String);

pub(super) fn render(report: &Report, config: &Config) -> String {
    let mut fields = vec![("status", report.status().into())];
    fields.extend(configuration_fields(config));
    fields.extend(publication_fields(report));
    fields.extend(delivery_fields(report, config));
    fields.extend(reliability_delivery_fields(report));
    fields.extend(super::traffic::fields(report));
    fields.extend(latency_fields(report));
    fields.extend(histogram_fields(
        &report.unreliable_send_latency,
        [
            "unreliable_send_latency_samples",
            "unreliable_send_latency_p50_upper_us",
            "unreliable_send_latency_p95_upper_us",
            "unreliable_send_latency_p99_upper_us",
        ],
    ));
    fields.extend(histogram_fields(
        &report.unreliable_scheduled_latency,
        [
            "unreliable_scheduled_latency_samples",
            "unreliable_scheduled_latency_p50_upper_us",
            "unreliable_scheduled_latency_p95_upper_us",
            "unreliable_scheduled_latency_p99_upper_us",
        ],
    ));
    fields.extend(publisher_timing_fields(report));
    fields.extend(churn_fields(report));
    fields.extend(outcome_fields(report));
    let header = fields
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(",");
    let row = fields
        .into_iter()
        .map(|(_, value)| value)
        .collect::<Vec<_>>()
        .join(",");
    format!("{header}\n{row}")
}

fn configuration_fields(config: &Config) -> Vec<Field> {
    vec![
        (
            "mode",
            if config.isolated_server {
                "loopback_isolated_server"
            } else {
                "loopback_same_process"
            }
            .into(),
        ),
        ("payload_validation", "full_body".into()),
        (
            "reliable_delivery",
            (config.unreliable_percent == 0).to_string(),
        ),
        ("unreliable_percent", config.unreliable_percent.to_string()),
        ("max_reliable_requests_in_flight_per_publisher", "1".into()),
        (
            "publisher_sequencing",
            "sequential_mixed_profile_waits_only_for_reliable_ack".into(),
        ),
        (
            "unreliable_submission_scope",
            "local_transport_not_remote_acceptance".into(),
        ),
        (
            "unreliable_deficit_scope",
            "not_observed_by_drain_deadline_any_pipeline_stage".into(),
        ),
        ("histogram_subbins_per_doubling", "64".into()),
        ("publishers", config.publishers.to_string()),
        ("topics", config.topics.to_string()),
        (
            "subscribers_per_topic",
            config.subscribers_per_topic.to_string(),
        ),
        ("slow_subscribers", config.slow_subscribers.to_string()),
        ("churn_clients", config.churn_clients.to_string()),
        (
            "churn_interval_ms",
            config.churn_interval.as_millis().to_string(),
        ),
        ("connection_budget", config.connection_budget().to_string()),
        ("payload_bytes", config.payload_bytes.to_string()),
        (
            "rate_per_publisher_per_s",
            config.rate_per_publisher.to_string(),
        ),
        ("burst", config.burst.to_string()),
        ("duration_s", config.duration.as_secs().to_string()),
        ("warmup_s", config.warmup.as_secs().to_string()),
        (
            "drain_timeout_s",
            config.drain_timeout.as_secs().to_string(),
        ),
        ("workers", config.workers.to_string()),
        ("server_workers", config.server_workers.to_string()),
        ("command_capacity", config.command_capacity.to_string()),
        ("mailbox_capacity", config.mailbox_capacity.to_string()),
        (
            "delivery_batch_size",
            config.delivery_batch_size.to_string(),
        ),
    ]
}

fn publication_fields(report: &Report) -> Vec<Field> {
    let counts = &report.publications;
    vec![
        (
            "planned_measured_publications",
            counts.planned_measured.to_string(),
        ),
        (
            "attempted_publications_total",
            counts.attempted_total.to_string(),
        ),
        (
            "accepted_publications_total",
            counts.accepted_total.to_string(),
        ),
        (
            "attempted_measured_publications",
            counts.attempted_measured.to_string(),
        ),
        (
            "accepted_measured_publications",
            counts.accepted_measured.to_string(),
        ),
        ("unsent_measured_publications", counts.unsent().to_string()),
        ("unconfirmed_publications", counts.unconfirmed().to_string()),
        (
            "unreliable_attempted_total",
            counts.unreliable_attempted_total.to_string(),
        ),
        (
            "unreliable_attempted_measured",
            counts.unreliable_attempted_measured.to_string(),
        ),
        (
            "unreliable_submitted_total",
            counts.unreliable_submitted_total.to_string(),
        ),
        (
            "unreliable_submitted_measured",
            counts.unreliable_submitted_measured.to_string(),
        ),
        (
            "unreliable_local_submission_failures",
            counts.unsubmitted_unreliable().to_string(),
        ),
    ]
}

fn delivery_fields(report: &Report, config: &Config) -> Vec<Field> {
    let counts = report.deliveries.combined(&report.unreliable_deliveries);
    let per_second = counts.per_second(config.duration);
    let payload_mbps = counts.payload_mbps(config.duration, config.payload_bytes);
    vec![
        (
            "expected_delivery_basis",
            "reliable_acks_plus_local_datagram_submissions".into(),
        ),
        (
            "expected_deliveries_total",
            counts.expected_total.to_string(),
        ),
        (
            "observed_deliveries_total",
            counts.observed_total.to_string(),
        ),
        ("missing_deliveries_total", counts.missing.to_string()),
        ("excess_deliveries_total", counts.excess.to_string()),
        (
            "expected_measured_deliveries",
            counts.expected_measured.to_string(),
        ),
        ("measured_deliveries", counts.measured.to_string()),
        (
            "measured_window_deliveries",
            counts.within_window.to_string(),
        ),
        (
            "measured_window_deliveries_per_s",
            format!("{per_second:.3}"),
        ),
        ("measured_window_payload_mbps", format!("{payload_mbps:.3}")),
        ("window_arrivals", counts.window_arrivals.to_string()),
        (
            "window_arrivals_per_second",
            format!("{:.3}", counts.arrivals_per_second(config.duration)),
        ),
        (
            "window_arrivals_payload_mbps",
            format!(
                "{:.3}",
                counts.arrivals_payload_mbps(config.duration, config.payload_bytes)
            ),
        ),
    ]
}

fn reliability_delivery_fields(report: &Report) -> Vec<Field> {
    let reliable = &report.deliveries;
    let unreliable = &report.unreliable_deliveries;
    vec![
        (
            "reliable_expected_deliveries",
            reliable.expected_total.to_string(),
        ),
        (
            "reliable_verified_deliveries",
            reliable.observed_total.to_string(),
        ),
        ("reliable_missing_deliveries", reliable.missing.to_string()),
        ("reliable_excess_deliveries", reliable.excess.to_string()),
        (
            "unreliable_offered_deliveries",
            unreliable.expected_total.to_string(),
        ),
        (
            "unreliable_verified_deliveries",
            unreliable.observed_total.to_string(),
        ),
        (
            "unreliable_unobserved_deliveries",
            unreliable.missing.to_string(),
        ),
        (
            "unreliable_excess_deliveries",
            unreliable.excess.to_string(),
        ),
        (
            "reliable_window_arrivals",
            reliable.window_arrivals.to_string(),
        ),
        (
            "unreliable_window_arrivals",
            unreliable.window_arrivals.to_string(),
        ),
        (
            "delivery_latency_scope",
            "received_reliable_publications_scheduled_during_measurement".into(),
        ),
        (
            "unreliable_latency_scope",
            "received_unreliable_publications_scheduled_during_measurement_survivors_only".into(),
        ),
    ]
}

fn latency_fields(report: &Report) -> Vec<Field> {
    vec![
        (
            "send_latency_samples",
            report.send_latency.count().to_string(),
        ),
        (
            "send_latency_p50_upper_us",
            percentile(&report.send_latency, 50),
        ),
        (
            "send_latency_p95_upper_us",
            percentile(&report.send_latency, 95),
        ),
        (
            "send_latency_p99_upper_us",
            percentile(&report.send_latency, 99),
        ),
        (
            "scheduled_latency_samples",
            report.scheduled_latency.count().to_string(),
        ),
        (
            "scheduled_latency_p50_upper_us",
            percentile(&report.scheduled_latency, 50),
        ),
        (
            "scheduled_latency_p95_upper_us",
            percentile(&report.scheduled_latency, 95),
        ),
        (
            "scheduled_latency_p99_upper_us",
            percentile(&report.scheduled_latency, 99),
        ),
    ]
}

fn percentile(histogram: &LatencyHistogram, percentile: u32) -> String {
    histogram
        .percentile_upper_bound(percentile)
        .map(|duration| duration.as_nanos().div_ceil(1_000).to_string())
        .unwrap_or_else(|| "NA".into())
}

fn publisher_timing_fields(report: &Report) -> Vec<Field> {
    let mut fields = vec![
        (
            "publisher_timing_scope",
            "scheduled_measurement_publications".into(),
        ),
        (
            "publish_ack_latency_scope",
            "reliable_successful_replies_including_after_window".into(),
        ),
        (
            "sender_schedule_lateness_scope",
            "all_attempted_sends".into(),
        ),
    ];
    fields.extend(histogram_fields(
        &report.publish_ack_latency,
        [
            "publish_ack_latency_samples",
            "publish_ack_latency_p50_upper_us",
            "publish_ack_latency_p95_upper_us",
            "publish_ack_latency_p99_upper_us",
        ],
    ));
    fields.extend(histogram_fields(
        &report.schedule_lateness,
        [
            "sender_schedule_lateness_samples",
            "sender_schedule_lateness_p50_upper_us",
            "sender_schedule_lateness_p95_upper_us",
            "sender_schedule_lateness_p99_upper_us",
        ],
    ));
    fields
}

fn histogram_fields(histogram: &LatencyHistogram, names: [&'static str; 4]) -> [Field; 4] {
    let [samples, p50, p95, p99] = names;
    [
        (samples, histogram.count().to_string()),
        (p50, percentile(histogram, 50)),
        (p95, percentile(histogram, 95)),
        (p99, percentile(histogram, 99)),
    ]
}

fn churn_fields(report: &Report) -> Vec<Field> {
    let counts = &report.churn;
    vec![
        ("churn_cycles_started", counts.started.to_string()),
        ("churn_cycles_completed", counts.completed.to_string()),
        (
            "churn_cycles_stopped_at_end",
            counts.stopped_at_end.to_string(),
        ),
        ("churn_verified_deliveries", counts.received.to_string()),
        ("churn_failed_workers", counts.failed_workers.to_string()),
        (
            "churn_cycle_latency_samples",
            counts.latency.count().to_string(),
        ),
        (
            "churn_cycle_latency_p50_upper_us",
            percentile(&counts.latency, 50),
        ),
        (
            "churn_cycle_latency_p95_upper_us",
            percentile(&counts.latency, 95),
        ),
        (
            "churn_cycle_latency_p99_upper_us",
            percentile(&counts.latency, 99),
        ),
    ]
}

fn outcome_fields(report: &Report) -> Vec<Field> {
    let counts = &report.outcomes;
    vec![
        ("topology_failures", counts.topology_failures.to_string()),
        ("publisher_failures", counts.publisher_failures.to_string()),
        ("healthy_failures", counts.healthy_failures.to_string()),
        (
            "slow_resync_required",
            counts.slow_resync_required.to_string(),
        ),
        ("slow_not_triggered", counts.slow_not_triggered.to_string()),
        ("slow_failures", counts.slow_failures.to_string()),
        ("cleanup_failures", counts.cleanup_failures.to_string()),
    ]
}

pub(super) fn print_failures(report: &Report) {
    for failure in &report.failures {
        eprintln!("{failure}");
    }
    if report.deliveries.failed() {
        eprintln!(
            "Delivery mismatch: {} missing, {} excess; {} measured deliveries, {} expected",
            report.deliveries.missing,
            report.deliveries.excess,
            report.deliveries.measured,
            report.deliveries.expected_measured
        );
    }
    if report.publications.unconfirmed() != 0 {
        eprintln!(
            "{} publications have no successful acknowledgement",
            report.publications.unconfirmed()
        );
    }
    if report.publications.unsent() != 0 {
        eprintln!(
            "{} planned measured publications were not attempted",
            report.publications.unsent()
        );
    }
    if report.publications.unsubmitted_unreliable() != 0 {
        eprintln!(
            "{} datagram publications failed local submission",
            report.publications.unsubmitted_unreliable()
        );
    }
}
