use super::fixtures::{DeliveryScenario, TOPIC_ID, delivery_scenarios};
use super::measurement::{Dimensions, SamplingPlan, collect_samples, measure, report};
use broker::Broker;
use broker::application::broker_task::BrokerCommand;
use broker::domain::topic_registry::PublishError;
use std::time::Duration;

const DELIVERY_SAMPLING: SamplingPlan = SamplingPlan {
    warmup: 64,
    samples: 1000,
};
const BACKLOG_SAMPLING: SamplingPlan = SamplingPlan {
    warmup: 8,
    samples: 64,
};
const TOPIC_BACKLOG: usize = 64;

pub fn run() {
    for scenario in delivery_scenarios() {
        let mut broker = scenario.broker();
        let samples = collect_samples(DELIVERY_SAMPLING, || {
            measure_delivery(&mut broker, scenario)
        });
        let (enqueue, dispatch) = samples.into_iter().unzip();
        report(
            "synthetic_domain_enqueue_owned_payload",
            scenario.into(),
            DELIVERY_SAMPLING,
            enqueue,
        );
        let dimensions = Dimensions {
            backlog: 1,
            ..scenario.into()
        };
        report(
            "synthetic_domain_dispatch",
            dimensions,
            DELIVERY_SAMPLING,
            dispatch,
        );
    }
}

fn measure_delivery(broker: &mut Broker, scenario: DeliveryScenario) -> (Duration, Duration) {
    let message = scenario.message();
    let (queued, enqueue_time) = measure(|| broker.publish(message));
    queued.unwrap();
    assert!(matches!(
        broker.publish(scenario.message()),
        Err(PublishError::TopicQueueFull(_))
    ));
    let (dispatched, dispatch_time) = measure(|| broker.dispatch_next_topic_message(TOPIC_ID));
    let delivered = dispatched.unwrap().unwrap();
    scenario.assert_report(&delivered);
    scenario.drain_deliveries(broker, std::slice::from_ref(&delivered.message));
    (enqueue_time, dispatch_time)
}

pub fn topic_backlog() {
    for scenario in delivery_scenarios() {
        let samples = collect_samples(BACKLOG_SAMPLING, || measure_topic_backlog(scenario));
        let dimensions = Dimensions {
            backlog: TOPIC_BACKLOG,
            ..scenario.into()
        };
        report(
            "synthetic_application_publish_topic_backlog",
            dimensions,
            BACKLOG_SAMPLING,
            samples,
        );
    }
}

fn measure_topic_backlog(scenario: DeliveryScenario) -> Duration {
    let (mut broker, publication) = scenario.topic_backlog(TOPIC_BACKLOG);
    let (result, elapsed) = measure(|| publication.execute(&mut broker));
    let messages = scenario.assert_sequence(result.unwrap(), TOPIC_BACKLOG);
    scenario.drain_deliveries(&mut broker, &messages);
    elapsed
}
