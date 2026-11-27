use std::sync::atomic::{AtomicU64, Ordering};

/// Running totals of the events an operator needs to see: who was turned
/// away, what was dropped, and which limits were hit.
#[derive(Debug, Default)]
pub struct RelayMetrics {
    connections_accepted: AtomicU64,
    connections_refused: AtomicU64,
    connections_closed: AtomicU64,
    authentications_rejected: AtomicU64,
    sessions_expired: AtomicU64,
    slow_clients_disconnected: AtomicU64,
    clients_disconnected_by_service: AtomicU64,
    publications_rejected_busy: AtomicU64,
    publications_rate_limited: AtomicU64,
    publications_too_large: AtomicU64,
    unreliable_deliveries_dropped: AtomicU64,
    unreliable_mailbox_overflows: AtomicU64,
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
    /// Players disconnected because a service asked for it.
    pub clients_disconnected_by_service: u64,
    /// Publications rejected because the broker queue was full.
    pub publications_rejected_busy: u64,
    /// Player publications rejected by the publish rate limit.
    pub publications_rate_limited: u64,
    /// Publications refused because their delivery, once the relay has
    /// added the sender, would not fit in a frame.
    pub publications_too_large: u64,
    /// Unreliable deliveries dropped because they did not fit a datagram or
    /// the peer does not accept datagrams.
    pub unreliable_deliveries_dropped: u64,
    /// Unreliable messages not queued for a recipient because its mailbox
    /// was full: the recipient is receiving more than it can drain.
    pub unreliable_mailbox_overflows: u64,
}

impl RelayMetrics {
    pub(crate) fn connection_accepted(&self) {
        count(&self.connections_accepted);
    }

    pub(crate) fn connection_refused(&self) {
        count(&self.connections_refused);
    }

    pub(crate) fn connection_closed(&self) {
        count(&self.connections_closed);
    }

    pub(crate) fn authentication_rejected(&self) {
        count(&self.authentications_rejected);
    }

    pub(crate) fn session_expired(&self) {
        count(&self.sessions_expired);
    }

    pub(crate) fn slow_client_disconnected(&self) {
        count(&self.slow_clients_disconnected);
    }

    pub(crate) fn client_disconnected_by_service(&self) {
        count(&self.clients_disconnected_by_service);
    }

    pub(crate) fn publication_rejected_busy(&self) {
        count(&self.publications_rejected_busy);
    }

    pub(crate) fn publication_rate_limited(&self) {
        count(&self.publications_rate_limited);
    }

    pub(crate) fn publication_too_large(&self) {
        count(&self.publications_too_large);
    }

    pub(crate) fn unreliable_delivery_dropped(&self) {
        count(&self.unreliable_deliveries_dropped);
    }

    pub(crate) fn unreliable_mailbox_overflowed(&self, recipients: usize) {
        self.unreliable_mailbox_overflows
            .fetch_add(recipients as u64, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> RelayMetricsSnapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        RelayMetricsSnapshot {
            connections_accepted: read(&self.connections_accepted),
            connections_refused: read(&self.connections_refused),
            connections_closed: read(&self.connections_closed),
            authentications_rejected: read(&self.authentications_rejected),
            sessions_expired: read(&self.sessions_expired),
            slow_clients_disconnected: read(&self.slow_clients_disconnected),
            clients_disconnected_by_service: read(&self.clients_disconnected_by_service),
            publications_rejected_busy: read(&self.publications_rejected_busy),
            publications_rate_limited: read(&self.publications_rate_limited),
            publications_too_large: read(&self.publications_too_large),
            unreliable_deliveries_dropped: read(&self.unreliable_deliveries_dropped),
            unreliable_mailbox_overflows: read(&self.unreliable_mailbox_overflows),
        }
    }
}

fn count(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}
