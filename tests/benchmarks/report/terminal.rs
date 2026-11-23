use super::Report;
use crate::config::Config;
use crate::measurement::LatencyHistogram;

pub(super) fn render(report: &Report, config: &Config) -> String {
    [
        overview(report, config),
        "Generator: each publisher is sequential; mixed profiles wait for reliable ACKs before the next send; datagrams never wait for an application ACK".into(),
        publications(report),
        deliveries(report, config),
        "Latency scope: publications scheduled during measurement, including drain arrivals; send/receive timestamps are client-side".into(),
        percentiles("Send-to-receive latency", &report.send_latency),
        percentiles("Scheduled-to-receive (includes load-generator backlog) latency", &report.scheduled_latency),
        "Reliable latency samples above require observed delivery; unreliable latency samples describe received datagrams only, not missing publications".into(),
        percentiles("Unreliable send-to-receive latency", &report.unreliable_send_latency),
        percentiles("Unreliable scheduled-to-receive (includes load-generator backlog) latency", &report.unreliable_scheduled_latency),
        "Publisher timing scope: publications scheduled during measurement; ACK latency includes reliable successful replies after the window; schedule lateness includes all attempted sends".into(),
        percentiles("Publish ACK latency", &report.publish_ack_latency),
        percentiles("Sender schedule lateness", &report.schedule_lateness),
        churn(report, config),
        percentiles("Complete churn-cycle latency", &report.churn.latency),
        outcomes(report),
        super::traffic::terminal(report),
        failures(report),
    ]
    .join("\n")
}

fn overview(report: &Report, config: &Config) -> String {
    let mode = if config.isolated_server {
        "isolated benchmark relay role (separate process)"
    } else {
        "relay and clients in the same benchmark process"
    };
    format!(
        "Result: {}\nMode: {mode}; loopback QUIC; mTLS SERVICE clients\n{}\n{}\n{}\nValidation: full payload and topic; reliable subsequences ordered; unreliable loss/reordering allowed, duplicates rejected; one reliable request in flight per publisher",
        report.status().to_uppercase(),
        topology(config),
        schedule(config),
        runtime(config),
    )
}

fn topology(config: &Config) -> String {
    format!(
        "Topology: {} publishers; {} topics; {} healthy subscribers/topic; {} slow subscribers; {} churn workers",
        config.publishers,
        config.topics,
        config.subscribers_per_topic,
        config.slow_subscribers,
        config.churn_clients,
    )
}

fn schedule(config: &Config) -> String {
    format!(
        "Schedule: warmup={} s; measurement={} s; drain={} s; offered={}/s/publisher; burst={}; payload={} bytes; unreliable={}%",
        config.warmup.as_secs(),
        config.duration.as_secs(),
        config.drain_timeout.as_secs(),
        config.rate_per_publisher,
        config.burst,
        config.payload_bytes,
        config.unreliable_percent,
    )
}

fn runtime(config: &Config) -> String {
    let relay_workers = if config.isolated_server {
        config.server_workers
    } else {
        config.workers
    };
    format!(
        "Runtime: client workers={}; relay workers={}; connection budget={}; command capacity={}; mailbox capacity={}; delivery batch={}",
        config.workers,
        relay_workers,
        config.connection_budget(),
        config.command_capacity,
        config.mailbox_capacity,
        config.delivery_batch_size,
    )
}

fn publications(report: &Report) -> String {
    let counts = &report.publications;
    format!(
        "Publications scheduled for measurement: planned={} attempted={} accepted={} unsent={}; unreliable-submitted={}\nPublications (all phases): attempted={} accepted={} unconfirmed={}\nAccepted/unconfirmed refer only to reliable publications with ACK\nUnreliable publications (local submission, no ACK): attempted={} submitted={}; local-failures={}",
        counts.planned_measured,
        counts.attempted_measured,
        counts.accepted_measured,
        counts.unsent(),
        counts.unreliable_submitted_measured,
        counts.attempted_total,
        counts.accepted_total,
        counts.unconfirmed(),
        counts.unreliable_attempted_total,
        counts.unreliable_submitted_total,
        counts.unsubmitted_unreliable(),
    )
}

fn deliveries(report: &Report, config: &Config) -> String {
    let counts = &report.deliveries;
    let unreliable = &report.unreliable_deliveries;
    let combined = counts.combined(unreliable);
    format!(
        "Reliable deliveries (stable subscribers, all phases): expected={} verified={} missing={} excess={}\nReliable deliveries scheduled for measurement: expected={} verified={} within-window={} after-window={}\nUnreliable deliveries: offered={} verified={} not-observed={} excess={}\nUnreliable deficit means not observed before drain ended; it can include upstream, relay queues, downstream and drain cutoff\nActual measurement-window arrivals: {}; {:.3} deliveries/s; payload {:.3} Mbit/s\nScheduled-cohort within-window delivery rate: {:.3} deliveries/s; payload {:.3} Mbit/s",
        counts.expected_total,
        counts.observed_total,
        counts.missing,
        counts.excess,
        counts.expected_measured,
        counts.measured,
        counts.within_window,
        counts.measured.saturating_sub(counts.within_window),
        unreliable.expected_total,
        unreliable.observed_total,
        unreliable.missing,
        unreliable.excess,
        combined.window_arrivals,
        combined.arrivals_per_second(config.duration),
        combined.arrivals_payload_mbps(config.duration, config.payload_bytes),
        combined.per_second(config.duration),
        combined.payload_mbps(config.duration, config.payload_bytes),
    )
}

fn percentiles(name: &str, histogram: &LatencyHistogram) -> String {
    format!(
        "{name} (histogram upper bounds, ms): samples={}; p50={}; p95={}; p99={}",
        histogram.count(),
        percentile_ms(histogram, 50),
        percentile_ms(histogram, 95),
        percentile_ms(histogram, 99),
    )
}

fn percentile_ms(histogram: &LatencyHistogram, percentile: u32) -> String {
    histogram
        .percentile_upper_bound(percentile)
        .map(|duration| {
            format!(
                "{:.3}",
                duration.as_nanos().div_ceil(1_000) as f64 / 1_000.0
            )
        })
        .unwrap_or_else(|| "NA".into())
}

fn churn(report: &Report, config: &Config) -> String {
    let counts = &report.churn;
    format!(
        "Churn cycles: started={} completed={} verified-deliveries={} stopped-at-end={} failed-workers={}; interval={} ms\nComplete cycle: connect -> subscribe ACK -> valid delivery -> unsubscribe ACK -> close",
        counts.started,
        counts.completed,
        counts.received,
        counts.stopped_at_end,
        counts.failed_workers,
        config.churn_interval.as_millis(),
    )
}

fn outcomes(report: &Report) -> String {
    let counts = &report.outcomes;
    format!(
        "Slow subscribers: resynchronization-required={} not-triggered={} failed={}\nFailures: topology={} publishers={} healthy-subscribers={} churn-workers={} cleanup={}",
        counts.slow_resync_required,
        counts.slow_not_triggered,
        counts.slow_failures,
        counts.topology_failures,
        counts.publisher_failures,
        counts.healthy_failures,
        report.churn.failed_workers,
        counts.cleanup_failures,
    )
}

fn failures(report: &Report) -> String {
    if report.failures.is_empty() {
        return String::new();
    }
    format!("Error details:\n{}", report.failures.join("\n"))
}
