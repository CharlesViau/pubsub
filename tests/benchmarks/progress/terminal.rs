use super::Snapshot;
use crate::{config::Config, schedule::Schedule};
use std::time::Instant;

pub fn scenario(config: &Config) {
    if !config.terminal {
        return;
    }
    eprintln!("\nRELAY TERMINAL LOAD TEST");
    print_environment(config);
    print_workload(config);
    print_execution_plan(config);
    eprintln!(
        "Live counters include warmup and drain; final throughput uses the measurement window.\n"
    );
}

fn print_environment(config: &Config) {
    let mode = if config.isolated_server {
        "isolated relay process on loopback"
    } else {
        "shared process on loopback"
    };
    let build = if cfg!(debug_assertions) {
        "debug"
    } else {
        "optimized"
    };
    eprintln!("Mode: {mode} | build: {build}");
    eprintln!("Identity: temporary TLS certificates and mTLS service clients");
}

fn print_workload(config: &Config) {
    let publications_per_second = config.publishers as u128 * u128::from(config.rate_per_publisher);
    let deliveries_per_second = publications_per_second * config.subscribers_per_topic as u128;
    eprintln!(
        "Workload: {} publishers, {} topics, {} receiving clients, {} blocked clients",
        config.publishers,
        config.topics,
        config.healthy_subscribers(),
        config.slow_subscribers
    );
    eprintln!(
        "Churn: {} concurrent workers, {} ms between cycles",
        config.churn_clients,
        config.churn_interval.as_millis()
    );
    eprintln!("Each cycle: connect -> subscribe -> verify delivery -> unsubscribe -> close");
    eprintln!(
        "Traffic: {}% reliable with ACK; {}% unreliable with local submission only",
        100 - config.unreliable_percent,
        config.unreliable_percent
    );
    eprintln!(
        "Target: {publications_per_second} publication attempts/s, up to {deliveries_per_second} deliveries/s, {} payload bytes",
        config.payload_bytes
    );
}

fn print_execution_plan(config: &Config) {
    let server_workers = if config.isolated_server {
        config.server_workers
    } else {
        config.workers
    };
    eprintln!(
        "Phases: {} s warmup, {} s measurement, {} s drain",
        config.warmup.as_secs(),
        config.duration.as_secs(),
        config.drain_timeout.as_secs()
    );
    eprintln!(
        "Workers: {} load-generator / {server_workers} relay | connection budget: {}",
        config.workers,
        config.connection_budget()
    );
}

pub(super) fn sample(
    started: Instant,
    schedule: Schedule,
    previous: &Snapshot,
    current: &Snapshot,
    sampled_at: Instant,
) -> Instant {
    let now = Instant::now();
    let seconds = now.duration_since(sampled_at).as_secs_f64();
    let phase = if now < schedule.epoch + schedule.warmup {
        "warmup"
    } else if now < schedule.active_end() {
        "measurement"
    } else {
        "drain"
    };
    let publications = current.publications.saturating_sub(previous.publications) as f64 / seconds;
    let deliveries = current.deliveries.saturating_sub(previous.deliveries) as f64 / seconds;
    let unreliable = current
        .unreliable_submissions
        .saturating_sub(previous.unreliable_submissions) as f64
        / seconds;
    eprintln!(
        "[{:.1}s {phase}] reliable-ACK={} ({publications:.0}/s) | datagrams-submitted={} ({unreliable:.0}/s) | verified={} ({deliveries:.0}/s) | reconnects={} | slow-resync={} | failures={}",
        now.duration_since(started).as_secs_f64(),
        current.publications,
        current.unreliable_submissions,
        current.deliveries,
        current.cycles,
        current.resynchronized,
        current.failures
    );
    now
}
