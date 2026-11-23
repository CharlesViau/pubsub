use std::sync::atomic::{AtomicU64, Ordering};

/// Running totals of the events an operator needs to see: who was turned
/// away, what was dropped, and which limits were hit.
#[derive(Debug, Default)]
pub struct RelayMetrics {
    pub(crate) connections_accepted: AtomicU64,
    pub(crate) connections_refused: AtomicU64,
    pub(crate) connections_closed: AtomicU64,
    pub(crate) authentications_rejected: AtomicU64,
    pub(crate) sessions_expired: AtomicU64,
    pub(crate) slow_clients_disconnected: AtomicU64,
    pub(crate) publications_rejected_busy: AtomicU64,
    pub(crate) publications_rate_limited: AtomicU64,
    pub(crate) unreliable_deliveries_dropped: AtomicU64,
}

/// The totals at one moment. Every value only ever grows.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RelayMetricsSnapshot {
    /// Connections admitted as a player or a service.
    pub connections_accepted: u64,
    /// Connections refused because the connection limit was reached.
    pub connections_refused: u64,
    /// Admitted connections that have ended, for any reason.
    pub connections_closed: u64,
    /// Connections that failed to authenticate before their deadline.
    pub authentications_rejected: u64,
    /// Player sessions closed because their access token expired.
    pub sessions_expired: u64,
    /// Clients disconnected because a reliable message overflowed their mailbox.
    pub slow_clients_disconnected: u64,
    /// Publications rejected because the broker queue was full.
    pub publications_rejected_busy: u64,
    /// Player publications rejected by the publish rate limit.
    pub publications_rate_limited: u64,
    /// Unreliable deliveries dropped because they did not fit a datagram or
    /// the peer does not accept datagrams.
    pub unreliable_deliveries_dropped: u64,
}

impl RelayMetrics {
    pub fn snapshot(&self) -> RelayMetricsSnapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        RelayMetricsSnapshot {
            connections_accepted: read(&self.connections_accepted),
            connections_refused: read(&self.connections_refused),
            connections_closed: read(&self.connections_closed),
            authentications_rejected: read(&self.authentications_rejected),
            sessions_expired: read(&self.sessions_expired),
            slow_clients_disconnected: read(&self.slow_clients_disconnected),
            publications_rejected_busy: read(&self.publications_rejected_busy),
            publications_rate_limited: read(&self.publications_rate_limited),
            unreliable_deliveries_dropped: read(&self.unreliable_deliveries_dropped),
        }
    }
}

pub(crate) fn count(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}
