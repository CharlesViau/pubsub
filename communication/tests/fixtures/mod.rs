pub mod application_tls;
mod connection;
pub mod datagrams;
mod framed_stream;
mod framing;
pub mod requests;
mod sender;
mod stream;
mod tls;

pub use connection::*;
pub use framed_stream::*;
pub use framing::*;
use protocol::{Delivery, Frame, FrameCodec, Reliability, TopicId};
pub use sender::*;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
pub use stream::*;

pub const INITIAL_FRAGMENT_BYTES: usize = 1;
pub const SERVER_NAME: &str = "localhost";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

pub fn an_encoded_delivery() -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(
            Frame::delivery(Delivery {
                topic_id: TopicId(1),
                sender: protocol::ClientId::RELAY,
                reliability: Reliability::Reliable,
                payload: b"a pending delivery",
            }),
            &mut bytes,
        )
        .unwrap();
    bytes
}

pub fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the stream exchange timed out")
}
pub mod config;
