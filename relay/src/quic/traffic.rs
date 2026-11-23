use broker::ClientConnection;
use std::sync::Arc;

pub struct QuicTrafficObserver {
    connections: Vec<Arc<dyn ClientConnection>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct QuicTrafficSnapshot {
    pub udp_bytes_sent: u64,
    pub udp_datagrams_sent: u64,
    pub connections: usize,
}

impl QuicTrafficObserver {
    pub(super) fn new(connections: Vec<Arc<dyn ClientConnection>>) -> Self {
        Self { connections }
    }

    pub fn snapshot(&self) -> QuicTrafficSnapshot {
        let mut snapshot = QuicTrafficSnapshot {
            connections: self.connections.len(),
            ..QuicTrafficSnapshot::default()
        };
        for connection in &self.connections {
            let sent = connection.traffic();
            snapshot.udp_bytes_sent = snapshot.udp_bytes_sent.saturating_add(sent.udp_bytes_sent);
            snapshot.udp_datagrams_sent = snapshot
                .udp_datagrams_sent
                .saturating_add(sent.udp_datagrams_sent);
        }
        snapshot
    }
}
