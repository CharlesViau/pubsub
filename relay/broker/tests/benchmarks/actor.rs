use super::fixtures::burst::PendingBurst;
use super::fixtures::running_broker::RunningBrokerFixture;
use super::fixtures::{DeliveryScenario, delivery_scenarios};
use super::measurement::{Dimensions, SamplingPlan, report};
use broker::MessagePublisher;
use std::time::{Duration, Instant};

pub const RUNTIME_WORKERS: usize = 2;
const ROUNDTRIP_SAMPLING: SamplingPlan = SamplingPlan {
    warmup: 32,
    samples: 512,
};
const BURST_SAMPLING: SamplingPlan = SamplingPlan {
    warmup: 2,
    samples: 16,
};
const BURST_PUBLICATIONS: usize = 64;

pub async fn run() {
    for scenario in delivery_scenarios() {
        roundtrips(scenario).await;
        bursts(scenario).await;
    }
}

async fn roundtrips(scenario: DeliveryScenario) {
    let fixture = RunningBrokerFixture::start(scenario, 1);
    for _ in 0..ROUNDTRIP_SAMPLING.warmup {
        measure_roundtrip(&fixture).await;
    }
    let mut samples = Vec::with_capacity(ROUNDTRIP_SAMPLING.samples);
    for _ in 0..ROUNDTRIP_SAMPLING.samples {
        samples.push(measure_roundtrip(&fixture).await);
    }
    fixture.stop().await;
    let dimensions = Dimensions {
        workers: RUNTIME_WORKERS,
        ..scenario.into()
    };
    report(
        "synthetic_actor_single_in_flight_roundtrip",
        dimensions,
        ROUNDTRIP_SAMPLING,
        samples,
    );
}

async fn measure_roundtrip(fixture: &RunningBrokerFixture) -> Duration {
    let message = fixture.scenario.message();
    let started = Instant::now();
    let result = fixture.handle().publish(message).await;
    let elapsed = started.elapsed();
    let mut reports = result.unwrap().unwrap();
    assert_eq!(reports.len(), 1);
    let delivered = reports.pop().unwrap();
    fixture.scenario.assert_report(&delivered);
    fixture.drain(vec![delivered.message]).await;
    elapsed
}

async fn bursts(scenario: DeliveryScenario) {
    let fixture = RunningBrokerFixture::start(scenario, BURST_PUBLICATIONS);
    warm_up_bursts(&fixture).await;
    let mut samples = Vec::with_capacity(BURST_PUBLICATIONS * BURST_SAMPLING.samples);
    for _ in 0..BURST_SAMPLING.samples {
        let pending = PendingBurst::admit(&fixture, BURST_PUBLICATIONS).await;
        samples.extend(finish_burst(&fixture, pending).await);
    }
    fixture.stop().await;
    report_bursts(scenario, samples);
}

async fn warm_up_bursts(fixture: &RunningBrokerFixture) {
    for _ in 0..BURST_SAMPLING.warmup {
        let pending = PendingBurst::admit(fixture, BURST_PUBLICATIONS).await;
        pending.assert_queue_full(fixture);
        finish_burst(fixture, pending).await;
    }
}

async fn finish_burst(fixture: &RunningBrokerFixture, pending: PendingBurst) -> Vec<Duration> {
    let result = pending.release_and_collect_replies(fixture.scenario).await;
    fixture.drain(result.messages).await;
    result.latencies
}

fn report_bursts(scenario: DeliveryScenario, samples: Vec<Duration>) {
    let dimensions = Dimensions {
        backlog: BURST_PUBLICATIONS,
        workers: RUNTIME_WORKERS,
        ..scenario.into()
    };
    let sampling = SamplingPlan {
        warmup: BURST_PUBLICATIONS * BURST_SAMPLING.warmup,
        samples: BURST_PUBLICATIONS * BURST_SAMPLING.samples,
    };
    report(
        "synthetic_actor_gated_burst_admission_to_reply",
        dimensions,
        sampling,
        samples,
    );
}
