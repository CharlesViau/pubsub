//! What the publishers of the load test tried to send, and whether the run
//! did what its scenario asked.
//!
//! A message that could not be sent is a message that did not arrive. The
//! counts kept here make sure it is reported as such: loss is measured
//! against what was attempted, never against what happened to go through.

use std::fmt::Display;

/// The sends attempted on one kind of traffic during the measured window.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Sends {
    attempted: u64,
    failed: u64,
    first_failure: Option<String>,
}

impl Sends {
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
        self.attempted += other.attempted;
        self.failed += other.failed;
        if self.first_failure.is_none() {
            self.first_failure = other.first_failure;
        }
    }

    /// Every send the scenario called for, whether or not it went through.
    pub fn attempted(&self) -> u64 {
        self.attempted
    }

    pub fn failed(&self) -> u64 {
        self.failed
    }

    /// Why this traffic was not sent as the scenario asked, if it was not.
    fn problem(&self, traffic: &str) -> Option<String> {
        if self.attempted == 0 {
            return Some(format!("no {traffic} was sent"));
        }
        let reason = self.first_failure.as_deref()?;
        Some(format!(
            "{} of {} {traffic} sends failed, the first with: {reason}",
            self.failed, self.attempted
        ))
    }
}

/// The reasons the figures of a run do not describe its scenario. Empty when
/// every message the scenario called for was handed to the relay.
pub fn problems(inputs: &Sends, state: &Sends) -> Vec<String> {
    [inputs.problem("input"), state.problem("state")]
        .into_iter()
        .flatten()
        .collect()
}
