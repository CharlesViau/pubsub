//! What the server uses for a setting that is given neither as a flag nor in
//! the environment.
//!
//! Most defaults belong to the libraries and are read from their types, so no
//! value is written twice. The values written here are the ones this binary
//! decides for itself: settings a library leaves open, and those where a
//! server wants more than a library's cautious default.

use ::relay::ConnectionLimits;
use broker::BrokerSettings;

pub(super) const BIND_ADDRESS: &str = "127.0.0.1:5000";
pub(super) const LOG_LEVEL: &str = "info";
pub(super) const STATS_INTERVAL_SECS: u64 = 60;
pub(super) const SHUTDOWN_TIMEOUT_SECS: u64 = 10;

/// The relay on its own keeps one lane, which also keeps order across
/// topics. A server spreads reliable deliveries over several, so that one
/// lost packet delays fewer topics.
pub(super) const RELIABLE_LANES: usize = 8;

/// The relay on its own gives a service the mailbox of any client. A service
/// receives every player's traffic and the presence snapshot, so it needs
/// far more room.
pub(super) const SERVICE_MAILBOX_CAPACITY: usize = 4096;

/// The relay on its own applies no separate cap to the connections that have
/// not authenticated yet.
pub(super) const MAX_PENDING_CONNECTIONS: usize = 256;

/// The relay on its own leaves the idle timeout to the QUIC library. It is
/// stated here so that the help shows it and the keep-alive is checked
/// against it.
pub(super) const IDLE_TIMEOUT_SECS: u64 = 30;

/// The silence after which a connection is pinged: the transport's own.
pub(super) fn keep_alive_secs() -> u64 {
    ConnectionLimits::default()
        .keep_alive_interval
        .expect("connections are kept alive by default")
        .as_secs()
}

/// The pending messages of a topic registered at startup: as many as for a
/// topic created at runtime.
pub(super) fn topic_capacity() -> usize {
    BrokerSettings::default().dynamic_topic_capacity
}
