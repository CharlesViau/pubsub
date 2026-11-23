use super::fixtures::{DisconnectScenario, disconnect_scenarios};
use super::measurement::{SamplingPlan, collect_samples, measure, report};
use std::time::Duration;

const SAMPLING: SamplingPlan = SamplingPlan {
    warmup: 8,
    samples: 100,
};

pub fn run() {
    for scenario in disconnect_scenarios() {
        let samples = collect_samples(SAMPLING, || measure_disconnect(scenario));
        report(
            "synthetic_disconnect_sparse",
            scenario.into(),
            SAMPLING,
            samples,
        );
    }
}

fn measure_disconnect(scenario: DisconnectScenario) -> Duration {
    let mut broker = scenario.broker();
    let (_, elapsed) = measure(|| scenario.disconnect(&mut broker));
    scenario.assert_disconnected(broker);
    elapsed
}
