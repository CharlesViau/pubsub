#[path = "fixtures/quic_support.rs"]
pub(in crate::quic) mod fixtures;

#[path = "quic_support/client_connections.rs"]
mod client_connections;
#[path = "quic_support/delivery.rs"]
mod delivery;
#[path = "quic_support/encoding.rs"]
mod encoding;
#[path = "quic_support/publisher.rs"]
mod publisher;
#[path = "quic_support/traffic.rs"]
mod traffic;
