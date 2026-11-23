mod exchange;
mod peer;
mod request_progress;
mod tls;
mod unreliable_publications;

pub use exchange::*;
pub use peer::*;
pub use request_progress::*;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
pub(crate) use tls::trusted_tls;
pub use unreliable_publications::*;

pub const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
pub const SERVER_NAME: &str = "localhost";
pub const FRAME_PREFIX_BYTES: usize = size_of::<u16>();
const EXTENDED_FRAME_PREFIX_BYTES: usize = size_of::<u16>() + size_of::<u32>();
pub const SMALL_DATAGRAM_RECEIVE_BUFFER_BYTES: usize = 128;

pub fn an_unregistered_topic_id() -> broker::TopicId {
    broker::TopicId(3)
}

pub fn an_oversized_frame_prefix() -> [u8; EXTENDED_FRAME_PREFIX_BYTES] {
    [0xff; EXTENDED_FRAME_PREFIX_BYTES]
}

pub fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the QUIC operation timed out")
}
