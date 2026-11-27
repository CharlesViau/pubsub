mod authentication;
pub(crate) mod concurrency;
pub(crate) mod datagrams;
pub(crate) mod limits;
pub(crate) mod overload;
pub(crate) mod scripted_server;
mod server;
pub(crate) mod targeted_subscriptions;
mod tls;

use protocol::quantization::FallbackF32Codec;
use protocol::{ClientId, ClientSubscription, PublicationPermission, TopicId};
pub use server::*;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
pub use tls::*;

pub const SERVER_NAME: &str = "localhost";
pub const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
pub const QUANTIZED_SAMPLE: f32 = 12.34;
pub const RAW_SAMPLE: f32 = 2000.45;

pub fn a_client_id() -> ClientId {
    ClientId(42)
}

pub fn a_publication_permission() -> PublicationPermission {
    PublicationPermission {
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn a_client_subscription() -> ClientSubscription {
    ClientSubscription {
        client_id: a_client_id(),
        topic_id: a_topic_id(),
    }
}

pub fn a_topic_id() -> TopicId {
    TopicId(1)
}

pub fn another_topic_id() -> TopicId {
    TopicId(2)
}

pub fn an_unregistered_topic_id() -> TopicId {
    TopicId(3)
}

pub fn a_payload() -> &'static [u8] {
    b"first"
}

pub fn another_payload() -> &'static [u8] {
    b"second"
}

pub fn oversized_publication_error(
    payload: &[u8],
    maximum: usize,
) -> communication::MessageEncodeError {
    let length = scripted_server::encoded_frame(protocol::Frame {
        request_id: scripted_server::FIRST_REQUEST_ID,
        packet: protocol::Packet::Publish(protocol::Publish {
            topic_id: a_topic_id(),
            reliability: protocol::Reliability::Reliable,
            payload,
        }),
    })
    .len();
    protocol::EncodeError::FrameTooLarge { length, maximum }.into()
}

pub fn an_opaque_payload() -> &'static [u8] {
    &[0, 255, 128, 0]
}

pub fn a_fallback_codec() -> FallbackF32Codec {
    FallbackF32Codec::new(0.0..=100.0, 0.01).unwrap()
}

pub fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the client exchange timed out")
}
