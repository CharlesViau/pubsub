mod exchange;
mod peer;
mod tls;

pub use exchange::*;
pub use peer::*;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

pub const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
pub const SERVER_NAME: &str = "localhost";
pub const FRAME_PREFIX_BYTES: usize = size_of::<u32>();
pub const SMALL_DATAGRAM_CAPACITY: usize = 128;

pub fn an_unregistered_topic_id() -> broker::domain::topic::TopicId {
    broker::domain::topic::TopicId(3)
}

pub fn an_oversized_frame_prefix() -> [u8; FRAME_PREFIX_BYTES] {
    u32::try_from(protocol::FrameCodec::default().max_frame_length())
        .unwrap()
        .to_be_bytes()
}

pub fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the QUIC operation timed out")
}
