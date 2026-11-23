mod peer;
mod reply;
mod server;
mod wire;

pub(crate) use reply::{Reply, a_reply};
pub(crate) use server::a_scripted_server;

use crate::fixtures::{a_payload, a_topic_id};
use protocol::{Delivery, Frame, FrameCodec, Packet, Publish, Reliability, RequestId};

pub(crate) const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(250);
pub(crate) const ACCESS_TOKEN: &str = "a.private.access.token";
pub(crate) const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);
pub(crate) const RECEIVE_CANCELLATION_TIMEOUT: std::time::Duration =
    std::time::Duration::from_millis(50);
pub(crate) const FRAME_PREFIX_BYTES: usize = size_of::<u16>();
pub(crate) const UNKNOWN_CLOSE_CODE: u32 = 127;
pub(crate) const FIRST_REQUEST_ID: RequestId = RequestId(1);

pub(crate) fn wrong_request_identifier_error(expected: RequestId) -> communication::MessageError {
    protocol::ProtocolError::UnexpectedRequestId {
        expected,
        received: RequestId(expected.0 + 1),
    }
    .into()
}

pub(crate) fn unsupported_version_error() -> communication::MessageError {
    protocol::ProtocolError::Decode(protocol::DecodeError::UnsupportedVersion(
        protocol::PROTOCOL_VERSION + 1,
    ))
    .into()
}

pub(crate) fn a_delivery() -> Delivery<'static> {
    Delivery {
        topic_id: a_topic_id(),
        sender: protocol::ClientId::RELAY,
        reliability: Reliability::Reliable,
        payload: a_payload(),
    }
}

pub(crate) fn an_unreliable_publication() -> Frame<'static> {
    Frame {
        request_id: RequestId::UNSOLICITED,
        packet: Packet::Publish(Publish {
            topic_id: a_topic_id(),
            reliability: Reliability::Unreliable,
            payload: a_payload(),
        }),
    }
}

pub(crate) fn encoded_frame(frame: Frame<'_>) -> Vec<u8> {
    let mut encoded = Vec::new();
    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();
    encoded
}

pub(crate) fn an_unsupported_version_frame(frame: Frame<'_>) -> Vec<u8> {
    let mut bytes = encoded_frame(frame);
    bytes[FRAME_PREFIX_BYTES] = protocol::PROTOCOL_VERSION + 1;
    bytes
}
