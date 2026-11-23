use super::fixtures::{DeliveryScenario, DisconnectScenario};
use std::hint::black_box;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub struct SamplingPlan {
    pub warmup: usize,
    pub samples: usize,
}

#[derive(Default, Clone, Copy)]
pub struct Dimensions {
    pub payload_bytes: usize,
    pub subscribers: usize,
    pub topics: usize,
    pub subscribed_topics: usize,
    pub backlog: usize,
    pub workers: usize,
}

impl From<DeliveryScenario> for Dimensions {
    fn from(scenario: DeliveryScenario) -> Self {
        Self {
            payload_bytes: scenario.payload_bytes,
            subscribers: scenario.subscribers,
            topics: 1,
            subscribed_topics: 1,
            ..Self::default()
        }
    }
}

impl From<DisconnectScenario> for Dimensions {
    fn from(scenario: DisconnectScenario) -> Self {
        Self {
            subscribers: 1,
            topics: scenario.topics,
            subscribed_topics: scenario.subscribed_topics,
            ..Self::default()
        }
    }
}

pub fn collect_samples<T>(plan: SamplingPlan, mut sample: impl FnMut() -> T) -> Vec<T> {
    for _ in 0..plan.warmup {
        sample();
    }
    (0..plan.samples).map(|_| sample()).collect()
}

pub fn measure<T>(operation: impl FnOnce() -> T) -> (T, Duration) {
    let started = Instant::now();
    let result = black_box(operation());
    (result, started.elapsed())
}

pub fn report(name: &str, dimensions: Dimensions, plan: SamplingPlan, samples: Vec<Duration>) {
    let mut nanoseconds: Vec<_> = samples.into_iter().map(|time| time.as_nanos()).collect();
    nanoseconds.sort_unstable();
    let count = nanoseconds.len();
    let median = (nanoseconds[(count - 1) / 2] + nanoseconds[count / 2]) / 2;
    let p95 = nanoseconds[(count * 95).div_ceil(100) - 1];
    let p99 = nanoseconds[(count * 99).div_ceil(100) - 1];
    println!(
        "{name},{},{},{},{},{},{},{},{count},{median},{p95},{p99}",
        dimensions.payload_bytes,
        dimensions.subscribers,
        dimensions.topics,
        dimensions.subscribed_topics,
        dimensions.backlog,
        dimensions.workers,
        plan.warmup,
    );
}

pub fn print_header() {
    println!(
        "workload,payload_bytes,subscribers,topics,subscribed_topics,backlog,workers,warmup_samples,samples,median_ns,p95_ns,p99_ns"
    );
}

pub fn timer_baseline() {
    let plan = SamplingPlan {
        warmup: 0,
        samples: 10_000,
    };
    let samples = collect_samples(plan, || measure(|| ()).1);
    report(
        "synthetic_instant_pair",
        Dimensions::default(),
        plan,
        samples,
    );
}
