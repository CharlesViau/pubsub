//! What the publishers of the load test tried to send, and whether the run
//! did what its scenario asked.

use std::fmt::Display;
use std::time::Duration;

/// The sends attempted on one kind of traffic during the measured window.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Sends {
    planned: u64,
    attempted: u64,
    failed: u64,
    first_failure: Option<String>,
    max_scheduling_delay: Duration,
}

impl Sends {
    pub fn for_plan(planned: u64) -> Self {
        Self {
            planned,
            ..Self::default()
        }
    }

    /// Counts one attempt, and keeps the reason of the first one that failed.
    pub fn record<E: Display>(&mut self, outcome: Result<(), E>) {
        self.attempted += 1;
        if let Err(error) = outcome {
            self.failed += 1;
            self.first_failure.get_or_insert_with(|| error.to_string());
        }
    }

    /// Adds what another publisher of the same traffic attempted.
    pub fn merge(&mut self, other: Self) {
        self.planned += other.planned;
        self.attempted += other.attempted;
        self.failed += other.failed;
        self.max_scheduling_delay = self.max_scheduling_delay.max(other.max_scheduling_delay);
        if self.first_failure.is_none() {
            self.first_failure = other.first_failure;
        }
    }

    pub fn planned(&self) -> u64 {
        self.planned
    }

    pub fn attempted(&self) -> u64 {
        self.attempted
    }

    pub fn failed(&self) -> u64 {
        self.failed
    }

    pub fn missed(&self) -> u64 {
        self.planned.saturating_sub(self.attempted)
    }

    pub fn record_scheduling_delay(&mut self, delay: Duration) {
        self.max_scheduling_delay = self.max_scheduling_delay.max(delay);
    }

    pub fn max_scheduling_delay(&self) -> Duration {
        self.max_scheduling_delay
    }

    fn problems(&self, traffic: &str) -> Vec<String> {
        if self.planned == 0 {
            return vec![format!("no {traffic} was sent")];
        }
        let mut problems = Vec::new();
        if self.missed() != 0 {
            problems.push(format!(
                "{} of {} planned {traffic} sends were missed",
                self.missed(),
                self.planned
            ));
        }
        if let Some(reason) = &self.first_failure {
            problems.push(format!(
                "{} of {} {traffic} sends failed, the first with: {reason}",
                self.failed, self.attempted
            ));
        }
        problems
    }
}

/// The reasons the figures of a run do not describe its scenario. Empty when
/// every message the scenario called for was handed to the relay.
pub fn problems(inputs: &Sends, state: &Sends) -> Vec<String> {
    [inputs.problems("input"), state.problems("state")]
        .into_iter()
        .flatten()
        .collect()
}
