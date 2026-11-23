use crate::config::Config;
use crate::traffic_profile::TrafficProfile;
use communication::Reliability;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub struct Schedule {
    pub epoch: Instant,
    pub warmup: Duration,
    pub active: Duration,
    pub drain: Duration,
    rate: u64,
    burst: u64,
    profile: TrafficProfile,
}

impl Schedule {
    pub fn new(config: &Config, epoch: Instant) -> Self {
        Self {
            epoch,
            warmup: config.warmup,
            active: config.warmup + config.duration,
            drain: config.drain_timeout,
            rate: config.rate_per_publisher,
            burst: config.burst as u64,
            profile: TrafficProfile::new(config.unreliable_percent),
        }
    }

    pub fn total_publications(self) -> u64 {
        self.active.as_secs() * self.rate
    }

    pub fn profile(self) -> TrafficProfile {
        self.profile
    }

    pub fn reliability(self, sequence: u64) -> Reliability {
        self.profile.reliability(sequence)
    }

    pub fn measured_publications(self) -> u64 {
        let warmup_count = u128::from(self.warmup.as_secs()) * u128::from(self.rate);
        let burst = u128::from(self.burst);
        let first_measured = warmup_count.div_ceil(burst) * burst;
        self.total_publications() - first_measured.min(u128::from(self.total_publications())) as u64
    }

    pub fn offset(self, sequence: u64) -> Duration {
        let first_in_burst = sequence / self.burst * self.burst;
        let nanoseconds = u128::from(first_in_burst) * 1_000_000_000 / u128::from(self.rate);
        Duration::from_nanos(nanoseconds as u64)
    }

    pub fn measured(self, offset: Duration) -> bool {
        offset >= self.warmup && offset < self.active
    }
    pub fn active_end(self) -> Instant {
        self.epoch + self.active
    }
    pub fn drain_end(self) -> Instant {
        self.active_end() + self.drain
    }
}
