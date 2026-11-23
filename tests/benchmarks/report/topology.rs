use crate::config::Config;
use crate::workload::{RunResult, SubscriberResult};

pub(super) fn failures(config: &Config, result: &RunResult) -> Vec<String> {
    let mut failures = Vec::new();
    if !identifiers_match(
        result.publishers.iter().map(|publisher| publisher.id),
        config.publishers,
    ) {
        failures.push("Publisher outcomes do not match the configured unique identifiers".into());
    }
    if !subscribers_match(&result.subscribers, config) {
        failures.push(
            "Healthy subscriber outcomes do not match the configured counts per topic".into(),
        );
    }
    if result.slow_subscribers.len() != config.slow_subscribers {
        failures.push(format!(
            "Expected {} slow subscriber outcomes, received {}",
            config.slow_subscribers,
            result.slow_subscribers.len()
        ));
    }
    if !identifiers_match(
        result.churn.iter().map(|worker| worker.id),
        config.churn_clients,
    ) {
        failures
            .push("Churn outcomes do not match the configured unique worker identifiers".into());
    }
    failures
}

fn identifiers_match(identifiers: impl ExactSizeIterator<Item = usize>, expected: usize) -> bool {
    if identifiers.len() != expected {
        return false;
    }
    let mut seen = vec![false; expected];
    for identifier in identifiers {
        let Some(observed) = seen.get_mut(identifier) else {
            return false;
        };
        if *observed {
            return false;
        }
        *observed = true;
    }
    true
}

fn subscribers_match(subscribers: &[SubscriberResult], config: &Config) -> bool {
    if subscribers.len() != config.healthy_subscribers() {
        return false;
    }
    let mut per_topic = vec![0; config.topics];
    for subscriber in subscribers {
        let topic = subscriber.topic.0 as usize;
        if topic == 0 || topic > config.topics {
            return false;
        }
        per_topic[topic - 1] += 1;
    }
    per_topic
        .into_iter()
        .all(|count| count == config.subscribers_per_topic)
}
