use super::sends::Sends;

mod receiving;
mod scheduling;

pub use receiving::*;
pub use scheduling::*;

pub const A_REASON: &str = "the datagram is too large";
pub const ANOTHER_REASON: &str = "the connection is closed";

pub fn some_sends() -> SendsBuilder {
    SendsBuilder {
        outcomes: Vec::new(),
    }
}

/// Traffic whose every send went through.
pub fn everything_sent() -> Sends {
    some_sends().accepted(4).build()
}

pub struct SendsBuilder {
    outcomes: Vec<Result<(), String>>,
}

impl SendsBuilder {
    pub fn accepted(mut self, count: usize) -> Self {
        for _ in 0..count {
            self.outcomes.push(Ok(()));
        }
        self
    }

    pub fn failed(mut self, count: usize) -> Self {
        for _ in 0..count {
            self = self.failed_because(A_REASON);
        }
        self
    }

    pub fn failed_because(mut self, reason: &str) -> Self {
        self.outcomes.push(Err(reason.to_owned()));
        self
    }

    pub fn build(self) -> Sends {
        let mut sends = Sends::for_plan(self.outcomes.len() as u64);
        for outcome in self.outcomes {
            sends.record(outcome);
        }
        sends
    }
}
