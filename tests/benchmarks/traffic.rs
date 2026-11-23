use ::relay::QuicTrafficSnapshot;
use std::io;
use std::time::Duration;

pub use crate::server::control::{TrafficSample, invalid_snapshot};

#[derive(Debug, Clone, Copy)]
pub struct TrafficMeasurement {
    pub setup: QuicTrafficSnapshot,
    pub udp_bytes_sent: u64,
    pub udp_datagrams_sent: u64,
    pub elapsed: Duration,
}

impl TrafficMeasurement {
    pub fn between(
        before: QuicTrafficSnapshot,
        after: QuicTrafficSnapshot,
        elapsed: Duration,
    ) -> io::Result<Self> {
        if before.connections != after.connections || elapsed.is_zero() {
            return Err(invalid_snapshot(
                "traffic observation membership or duration is invalid",
            ));
        }
        let udp_bytes_sent = after
            .udp_bytes_sent
            .checked_sub(before.udp_bytes_sent)
            .ok_or_else(|| invalid_snapshot("the sent-byte counter moved backwards"))?;
        let udp_datagrams_sent = after
            .udp_datagrams_sent
            .checked_sub(before.udp_datagrams_sent)
            .ok_or_else(|| invalid_snapshot("the sent-datagram counter moved backwards"))?;
        Ok(Self {
            setup: before,
            udp_bytes_sent,
            udp_datagrams_sent,
            elapsed,
        })
    }

    pub fn bytes_per_delivery(&self, verified_deliveries: u64) -> Option<f64> {
        (verified_deliveries != 0).then(|| self.udp_bytes_sent as f64 / verified_deliveries as f64)
    }

    pub fn udp_payload_mbps(&self) -> f64 {
        self.udp_bytes_sent as f64 * 8.0 / self.elapsed.as_secs_f64() / 1_000_000.0
    }
}
