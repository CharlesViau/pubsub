mod activity;
mod terminal;

pub use activity::Activity;
pub use terminal::scenario;

use crate::schedule::Schedule;
use std::time::{Duration, Instant};
use tokio::time::{MissedTickBehavior, interval_at, sleep_until};

const UPDATE_INTERVAL: Duration = Duration::from_secs(1);

pub struct Progress {
    enabled: bool,
    participants: Vec<Activity>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub publications: u64,
    pub unreliable_submissions: u64,
    pub deliveries: u64,
    pub cycles: u64,
    pub failures: u64,
    pub resynchronized: u64,
}

impl Progress {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            participants: Vec::new(),
        }
    }

    pub fn register(&mut self) -> Activity {
        if !self.enabled {
            return Activity::default();
        }
        let activity = Activity::enabled();
        self.participants.push(activity.clone());
        activity
    }

    pub fn snapshot(&self) -> Snapshot {
        let mut total = Snapshot::default();
        for participant in &self.participants {
            let current = participant.snapshot();
            total.publications += current.publications;
            total.unreliable_submissions += current.unreliable_submissions;
            total.deliveries += current.deliveries;
            total.cycles += current.cycles;
            total.failures += current.failures;
            total.resynchronized += current.resynchronized;
        }
        total
    }

    pub async fn observe(&self, started: Instant, schedule: Schedule) {
        if !self.enabled {
            return;
        }
        let mut ticks = interval_at((schedule.epoch + UPDATE_INTERVAL).into(), UPDATE_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut previous = Snapshot::default();
        let mut sampled_at = schedule.epoch;
        loop {
            tokio::select! {
                biased;
                () = sleep_until(schedule.drain_end().into()) => {
                    terminal::sample(started, schedule, &previous, &self.snapshot(), sampled_at);
                    return;
                }
                _ = ticks.tick() => {
                    let current = self.snapshot();
                    sampled_at = terminal::sample(started, schedule, &previous, &current, sampled_at);
                    previous = current;
                }
            }
        }
    }
}
