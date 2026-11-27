use std::time::Duration;
use tokio::time::{Instant, Interval, interval_at};

pub struct PublicationSchedule {
    sending_deadline: Instant,
    ticks: Interval,
    planned: u64,
    remaining: u64,
}

impl PublicationSchedule {
    pub fn new(first: Instant, end: Instant, hz: u32) -> Self {
        let duration = end.saturating_duration_since(first);
        let count =
            (duration.as_nanos() * u128::from(hz)).div_ceil(Duration::from_secs(1).as_nanos());
        let planned = u64::try_from(count).expect("the publication count fits in u64");
        let period = publication_period(hz);
        Self {
            sending_deadline: end + period,
            ticks: interval_at(first, period),
            planned,
            remaining: planned,
        }
    }

    /// Membership is determined by the plan. One final publication period
    /// permits timer jitter without letting an overloaded generator run forever.
    pub async fn next_tick(&mut self) -> Option<Instant> {
        if self.remaining == 0 {
            return None;
        }
        let scheduled = self.ticks.tick().await;
        if Instant::now() >= self.sending_deadline {
            self.remaining = 0;
            return None;
        }
        self.remaining -= 1;
        Some(scheduled)
    }

    pub fn planned(&self) -> u64 {
        self.planned
    }
}

pub fn publication_period(hz: u32) -> Duration {
    Duration::from_secs(1) / hz
}
