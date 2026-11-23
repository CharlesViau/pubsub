use super::scripted_server::{a_delivery, encoded_frame};
use super::{a_payload, another_payload};
use protocol::{Delivery, Frame, Packet, ProtocolError, Reliability, RequestId};

pub fn an_unreliable_delivery() -> Delivery<'static> {
    Delivery {
        reliability: Reliability::Unreliable,
        ..a_delivery()
    }
}

pub fn an_unreliable_frame() -> Vec<u8> {
    encoded_frame(Frame::delivery(an_unreliable_delivery()))
}

pub fn mixed_deliveries() -> [(Vec<u8>, Reliability); 2] {
    [
        (another_payload().to_vec(), Reliability::Unreliable),
        (a_payload().to_vec(), Reliability::Reliable),
    ]
}

pub fn a_second_unreliable_frame() -> Vec<u8> {
    encoded_frame(Frame::delivery(Delivery {
        payload: another_payload(),
        ..an_unreliable_delivery()
    }))
}

pub fn invalid_datagrams() -> [(&'static str, Vec<u8>, ProtocolError); 5] {
    let mut incomplete = an_unreliable_frame();
    incomplete.pop();
    let mut multiple_frames = an_unreliable_frame();
    multiple_frames.extend_from_slice(&a_second_unreliable_frame());
    [
        (
            "truncated frame",
            incomplete,
            ProtocolError::IncompleteFrame,
        ),
        (
            "multiple frames",
            multiple_frames,
            ProtocolError::TrailingBytes,
        ),
        (
            "reliable payload",
            encoded_frame(Frame::delivery(a_delivery())),
            ProtocolError::UnexpectedReliability,
        ),
        (
            "reply packet",
            encoded_frame(Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::PublishAccepted,
            }),
            ProtocolError::UnexpectedPacket,
        ),
        (
            "solicited delivery",
            encoded_frame(Frame {
                request_id: RequestId(1),
                packet: Packet::Delivery(an_unreliable_delivery()),
            }),
            ProtocolError::UnexpectedRequestId {
                expected: RequestId::UNSOLICITED,
                received: RequestId(1),
            },
        ),
    ]
}
