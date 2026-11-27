use std::num::NonZeroUsize;
use std::time::Duration;
use transport::quic::ConnectionLimits;

/// Valid limits, to be made invalid or unusual one setting at a time.
pub fn some_limits() -> ConnectionLimitsBuilder {
    ConnectionLimitsBuilder {
        limits: ConnectionLimits::default(),
    }
}

pub struct ConnectionLimitsBuilder {
    limits: ConnectionLimits,
}

impl ConnectionLimitsBuilder {
    pub fn with_receive_window(mut self, bytes: usize) -> Self {
        self.limits.receive_window_bytes = positive(bytes);
        self
    }

    pub fn with_send_window(mut self, bytes: usize) -> Self {
        self.limits.send_window_bytes = positive(bytes);
        self
    }

    pub fn with_datagram_receive_buffer(mut self, bytes: usize) -> Self {
        self.limits.datagram_receive_buffer_bytes = positive(bytes);
        self
    }

    pub fn with_keep_alive(mut self, interval: Duration) -> Self {
        self.limits.keep_alive_interval = Some(interval);
        self
    }

    pub fn without_keep_alive(mut self) -> Self {
        self.limits.keep_alive_interval = None;
        self
    }

    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.limits.idle_timeout = Some(timeout);
        self
    }

    pub fn build(self) -> ConnectionLimits {
        self.limits
    }
}

fn positive(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).expect("a fixture size is positive")
}
