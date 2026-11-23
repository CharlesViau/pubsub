mod metrics;
mod presence;
mod quic;
mod reliability;
pub(crate) mod request_handler;

pub use communication::quic::RequestTimeouts;
pub use metrics::{RelayMetrics, RelayMetricsSnapshot};
pub use quic::{
    ConnectionLimits, DEFAULT_DELIVERY_BATCH_SIZE, DEFAULT_MAX_TOPICS, MAX_RELIABLE_LANES,
    PublishRateLimit, QuicServer, QuicServerConfig, QuicServerConfigError, QuicServerError,
    QuicTrafficObserver, QuicTrafficSnapshot, RelayLimits, TopicConfig,
};

#[cfg(test)]
#[path = "../tests/fixtures/mod.rs"]
mod fixtures;

#[cfg(test)]
#[path = "../tests/mod.rs"]
mod tests;
