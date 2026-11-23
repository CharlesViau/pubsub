mod acceptor;
mod authentication;
mod client_connection;
mod config;
mod delivery_encoding_cache;
mod error;
mod listener;
mod requests;
mod server;
mod traffic;

pub use config::{
    ConnectionLimits, DEFAULT_DELIVERY_BATCH_SIZE, DEFAULT_MAX_TOPICS, MAX_RELIABLE_LANES,
    PublishRateLimit, QuicServerConfig, QuicServerConfigError, RelayLimits, TopicConfig,
};
pub use error::QuicServerError;
pub use server::QuicServer;
pub use traffic::{QuicTrafficObserver, QuicTrafficSnapshot};

use crate::RequestTimeouts;
use error::ClientError;

#[cfg(test)]
#[path = "../../tests/quic_support.rs"]
mod support_tests;
