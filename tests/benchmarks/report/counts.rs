use crate::config::Config;
use crate::topic_assignment::round_robin_topic;
use crate::workload::{PublisherResult, RunResult, SlowResult};
use communication::Reliability;
use std::time::Duration;

pub(super) struct PublicationCounts {
    pub planned_measured: u64,
    pub attempted_total: u64,
    pub accepted_total: u64,
    pub attempted_measured: u64,
    pub accepted_measured: u64,
    pub unreliable_attempted_total: u64,
    pub unreliable_attempted_measured: u64,
    pub unreliable_submitted_total: u64,
    pub unreliable_submitted_measured: u64,
}

impl PublicationCounts {
    pub fn new(
        config: &Config,
        planned_per_publisher: u64,
        publishers: &[PublisherResult],
    ) -> Self {
        Self {
            planned_measured: planned_per_publisher * config.publishers as u64,
            attempted_total: publishers.iter().map(|publisher| publisher.attempted).sum(),
            accepted_total: publishers.iter().map(|publisher| publisher.accepted).sum(),
            attempted_measured: publishers
                .iter()
                .map(|publisher| publisher.attempted_measured)
                .sum(),
            accepted_measured: publishers
                .iter()
                .map(|publisher| publisher.accepted_measured)
                .sum(),
            unreliable_attempted_total: publishers
                .iter()
                .map(|publisher| publisher.unreliable_attempted)
                .sum(),
            unreliable_attempted_measured: publishers
                .iter()
                .map(|publisher| publisher.unreliable_attempted_measured)
                .sum(),
            unreliable_submitted_total: publishers
                .iter()
                .map(|publisher| publisher.unreliable_submitted)
                .sum(),
            unreliable_submitted_measured: publishers
                .iter()
                .map(|publisher| publisher.unreliable_submitted_measured)
                .sum(),
        }
    }

    pub fn unconfirmed(&self) -> u64 {
        self.attempted_total
            .saturating_sub(self.unreliable_attempted_total)
            .saturating_sub(self.accepted_total)
    }

    pub fn unsubmitted_unreliable(&self) -> u64 {
        self.unreliable_attempted_total
            .saturating_sub(self.unreliable_submitted_total)
    }

    pub fn unsent(&self) -> u64 {
        self.planned_measured
            .saturating_sub(self.attempted_measured)
    }
}

#[derive(Default)]
pub(super) struct DeliveryCounts {
    pub expected_total: u64,
    pub observed_total: u64,
    pub missing: u64,
    pub excess: u64,
    pub expected_measured: u64,
    pub measured: u64,
    pub within_window: u64,
    pub window_arrivals: u64,
}

impl DeliveryCounts {
    pub fn new(
        config: &Config,
        publications: &PublicationCounts,
        result: &RunResult,
        reliability: Reliability,
    ) -> Self {
        let (accepted, measured) = match reliability {
            Reliability::Reliable => (publications.accepted_total, publications.accepted_measured),
            Reliability::Unreliable => (
                publications.unreliable_submitted_total,
                publications.unreliable_submitted_measured,
            ),
        };
        let mut counts = Self {
            expected_total: accepted * config.subscribers_per_topic as u64,
            expected_measured: measured * config.subscribers_per_topic as u64,
            ..Self::default()
        };
        for subscriber in &result.subscribers {
            let measurements = match reliability {
                Reliability::Reliable => &subscriber.reliable,
                Reliability::Unreliable => &subscriber.unreliable,
            };
            counts.observed_total += measurements.received.iter().sum::<u64>();
            counts.measured += measurements.measured_deliveries;
            counts.within_window += measurements.window_deliveries;
            counts.window_arrivals += measurements.window_arrivals;
            for publisher in &result.publishers {
                let expected = if round_robin_topic(publisher.id, config.topics) == subscriber.topic
                {
                    match reliability {
                        Reliability::Reliable => publisher.accepted,
                        Reliability::Unreliable => publisher.unreliable_submitted,
                    }
                } else {
                    0
                };
                let observed = measurements
                    .received
                    .get(publisher.id)
                    .copied()
                    .unwrap_or(0);
                counts.missing += expected.saturating_sub(observed);
                counts.excess += observed.saturating_sub(expected);
            }
        }
        counts.missing = counts
            .missing
            .max(counts.expected_total.saturating_sub(counts.observed_total));
        counts.excess = counts
            .excess
            .max(counts.observed_total.saturating_sub(counts.expected_total));
        counts
    }

    pub fn failed(&self) -> bool {
        self.missing != 0 || self.excess != 0 || self.measured != self.expected_measured
    }

    pub fn combined(&self, other: &Self) -> Self {
        Self {
            expected_total: self.expected_total + other.expected_total,
            observed_total: self.observed_total + other.observed_total,
            missing: self.missing + other.missing,
            excess: self.excess + other.excess,
            expected_measured: self.expected_measured + other.expected_measured,
            measured: self.measured + other.measured,
            within_window: self.within_window + other.within_window,
            window_arrivals: self.window_arrivals + other.window_arrivals,
        }
    }

    pub fn per_second(&self, duration: Duration) -> f64 {
        self.within_window as f64 / duration.as_secs_f64()
    }

    pub fn payload_mbps(&self, duration: Duration, payload_bytes: usize) -> f64 {
        self.per_second(duration) * payload_bytes as f64 * 8.0 / 1_000_000.0
    }

    pub fn arrivals_per_second(&self, duration: Duration) -> f64 {
        self.window_arrivals as f64 / duration.as_secs_f64()
    }

    pub fn arrivals_payload_mbps(&self, duration: Duration, payload_bytes: usize) -> f64 {
        self.arrivals_per_second(duration) * payload_bytes as f64 * 8.0 / 1_000_000.0
    }
}

#[derive(Default)]
pub(super) struct OutcomeCounts {
    pub topology_failures: usize,
    pub publisher_failures: usize,
    pub healthy_failures: usize,
    pub slow_resync_required: usize,
    pub slow_not_triggered: usize,
    pub slow_failures: usize,
    pub cleanup_failures: usize,
}

impl OutcomeCounts {
    pub fn new(result: &RunResult, topology_failures: usize) -> Self {
        let mut counts = Self {
            topology_failures,
            publisher_failures: result
                .publishers
                .iter()
                .filter(|publisher| publisher.failure.is_some())
                .count(),
            healthy_failures: result
                .subscribers
                .iter()
                .filter(|subscriber| subscriber.failure.is_some())
                .count(),
            cleanup_failures: result.cleanup_errors.len(),
            ..Self::default()
        };
        for slow in &result.slow_subscribers {
            match slow {
                SlowResult::ResynchronizationRequired => counts.slow_resync_required += 1,
                SlowResult::NotTriggered => counts.slow_not_triggered += 1,
                SlowResult::Failed(_) => counts.slow_failures += 1,
            }
        }
        counts
    }

    pub fn failed(&self) -> bool {
        self.topology_failures != 0
            || self.publisher_failures != 0
            || self.healthy_failures != 0
            || self.slow_failures != 0
            || self.cleanup_failures != 0
    }
}
