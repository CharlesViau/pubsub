use super::sends::Sends;

pub const A_REASON: &str = "the datagram is too large";
pub const ANOTHER_REASON: &str = "the connection is closed";

pub fn some_sends() -> SendsBuilder {
    SendsBuilder {
        sends: Sends::default(),
    }
}

/// Traffic whose every send went through.
pub fn everything_sent() -> Sends {
    some_sends().accepted(4).build()
}

pub struct SendsBuilder {
    sends: Sends,
}

impl SendsBuilder {
    pub fn accepted(mut self, count: usize) -> Self {
        for _ in 0..count {
            self.sends.record(Ok::<(), &str>(()));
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
        self.sends.record(Err(reason));
        self
    }

    pub fn build(self) -> Sends {
        self.sends
    }
}
