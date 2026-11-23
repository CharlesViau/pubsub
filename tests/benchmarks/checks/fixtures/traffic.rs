use ::relay::QuicTrafficSnapshot;
use std::time::Duration;

pub const OBSERVATION_DURATION: Duration = Duration::from_secs(2);

pub fn before_traffic() -> QuicTrafficSnapshot {
    QuicTrafficSnapshot {
        udp_bytes_sent: 1_000,
        udp_datagrams_sent: 10,
        connections: 2,
    }
}

pub fn after_traffic() -> QuicTrafficSnapshot {
    QuicTrafficSnapshot {
        udp_bytes_sent: 4_000,
        udp_datagrams_sent: 30,
        connections: 2,
    }
}
