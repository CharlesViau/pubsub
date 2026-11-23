mod churn;
mod counts;
mod output;
mod terminal;
mod topology;
mod traffic;

use crate::config::Config;
use crate::measurement::LatencyHistogram;
use crate::traffic::TrafficMeasurement;
use crate::workload::{PublisherResult, RunResult, SlowResult, SubscriberResult};
use churn::ChurnCounts;
use communication::Reliability;
use counts::{DeliveryCounts, OutcomeCounts, PublicationCounts};

pub struct Report {
    traffic: Option<TrafficMeasurement>,
    publications: PublicationCounts,
    deliveries: DeliveryCounts,
    unreliable_deliveries: DeliveryCounts,
    outcomes: OutcomeCounts,
    churn: ChurnCounts,
    send_latency: LatencyHistogram,
    scheduled_latency: LatencyHistogram,
    unreliable_send_latency: LatencyHistogram,
    unreliable_scheduled_latency: LatencyHistogram,
    publish_ack_latency: LatencyHistogram,
    schedule_lateness: LatencyHistogram,
    failures: Vec<String>,
}

impl Report {
    pub fn new(config: &Config, planned_per_publisher: u64, result: RunResult) -> Self {
        let publications =
            PublicationCounts::new(config, planned_per_publisher, &result.publishers);
        let deliveries = DeliveryCounts::new(config, &publications, &result, Reliability::Reliable);
        let unreliable_deliveries =
            DeliveryCounts::new(config, &publications, &result, Reliability::Unreliable);
        let mut failures = topology::failures(config, &result);
        let outcomes = OutcomeCounts::new(&result, failures.len());
        let churn = ChurnCounts::new(&result.churn);
        let (send_latency, scheduled_latency) =
            merged_latencies(&result.subscribers, Reliability::Reliable);
        let (unreliable_send_latency, unreliable_scheduled_latency) =
            merged_latencies(&result.subscribers, Reliability::Unreliable);
        let (publish_ack_latency, schedule_lateness) =
            merged_publisher_latencies(&result.publishers);
        let traffic = result.traffic;
        failures.extend(failure_details(result));
        Self {
            traffic,
            publications,
            deliveries,
            unreliable_deliveries,
            outcomes,
            churn,
            send_latency,
            scheduled_latency,
            unreliable_send_latency,
            unreliable_scheduled_latency,
            publish_ack_latency,
            schedule_lateness,
            failures,
        }
    }

    pub fn write_csv(&self, config: &Config) {
        println!("{}", self.render_csv(config));
        output::print_failures(self);
    }

    pub fn render_csv(&self, config: &Config) -> String {
        output::render(self, config)
    }

    pub fn render_terminal(&self, config: &Config) -> String {
        terminal::render(self, config)
    }

    pub fn status(&self) -> &'static str {
        if self.publications.unconfirmed() != 0
            || self.publications.unsubmitted_unreliable() != 0
            || self.deliveries.failed()
            || self.unreliable_deliveries.excess != 0
            || self.unreliable_deliveries.measured > self.unreliable_deliveries.expected_measured
            || self.outcomes.failed()
            || self.churn.failed_workers != 0
        {
            return "failed";
        }
        if self.publications.unsent() != 0 {
            return "target_missed";
        }
        if self.unreliable_deliveries.missing != 0 {
            return "completed_with_loss";
        }
        "passed"
    }

    pub fn succeeded(&self) -> bool {
        matches!(self.status(), "passed" | "completed_with_loss")
    }
}

fn merged_latencies(
    subscribers: &[SubscriberResult],
    reliability: Reliability,
) -> (LatencyHistogram, LatencyHistogram) {
    let mut sent = LatencyHistogram::default();
    let mut scheduled = LatencyHistogram::default();
    for subscriber in subscribers {
        let measurements = match reliability {
            Reliability::Reliable => &subscriber.reliable,
            Reliability::Unreliable => &subscriber.unreliable,
        };
        sent.merge(&measurements.send_latency);
        scheduled.merge(&measurements.scheduled_latency);
    }
    (sent, scheduled)
}

fn merged_publisher_latencies(
    publishers: &[PublisherResult],
) -> (LatencyHistogram, LatencyHistogram) {
    let mut acknowledged = LatencyHistogram::default();
    let mut lateness = LatencyHistogram::default();
    for publisher in publishers {
        acknowledged.merge(&publisher.publish_ack_latency);
        lateness.merge(&publisher.schedule_lateness);
    }
    (acknowledged, lateness)
}

fn failure_details(result: RunResult) -> Vec<String> {
    let mut failures = result.cleanup_errors;
    for publisher in result.publishers {
        if let Some(reason) = publisher.failure {
            failures.push(format!("Publisher {}: {reason}", publisher.id));
        }
    }
    for (index, subscriber) in result.subscribers.into_iter().enumerate() {
        if let Some(reason) = subscriber.failure {
            failures.push(format!(
                "Healthy subscriber {index} on topic {}: {reason}",
                subscriber.topic.0
            ));
        }
    }
    for (index, slow) in result.slow_subscribers.into_iter().enumerate() {
        if let SlowResult::Failed(reason) = slow {
            failures.push(format!("Slow subscriber {index}: {reason}"));
        }
    }
    for worker in result.churn {
        if let Some(reason) = churn::failure_reason(&worker) {
            failures.push(format!("Churn worker {}: {reason}", worker.id));
        }
    }
    failures
}
