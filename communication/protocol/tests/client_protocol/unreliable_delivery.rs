use crate::fixtures::client_protocol::*;
use crate::fixtures::*;
use protocol::{
    ClientProtocol, DecodeError, FrameCodec, Packet, ProtocolError, Reliability, RequestId,
};
use std::num::NonZeroUsize;

#[test]
fn an_unreliable_delivery_borrows_the_datagram_payload() {
    let bytes = unreliable_delivery_bytes();

    let delivery = a_client_protocol()
        .decode_unreliable_delivery(&bytes)
        .unwrap();

    assert_eq!(
        (delivery, delivery.payload.as_ptr_range()),
        (
            a_delivery()
                .with_reliability(Reliability::Unreliable)
                .build(),
            reference_delivery_payload(&bytes).as_ptr_range()
        )
    );
}

#[test]
fn a_datagram_cannot_claim_reliable_delivery() {
    let bytes = reliable_delivery_bytes();

    let result = a_client_protocol().decode_unreliable_delivery(&bytes);

    assert_eq!(result, Err(ProtocolError::UnexpectedReliability));
}

#[test]
fn a_datagram_requires_an_unsolicited_delivery_packet() {
    let protocol = a_client_protocol();
    let packets = [
        (RequestId::UNSOLICITED, ProtocolError::UnexpectedPacket),
        (
            a_request_id(),
            ProtocolError::UnexpectedRequestId {
                expected: RequestId::UNSOLICITED,
                received: a_request_id(),
            },
        ),
    ];

    for (request_id, expected) in packets {
        let bytes = encoded_frame(
            a_frame()
                .with_request_id(request_id)
                .with_packet(Packet::PublishAccepted)
                .build(),
        );

        let result = protocol.decode_unreliable_delivery(&bytes);

        assert_eq!(result, Err(expected));
    }
}

#[test]
fn each_datagram_must_contain_exactly_one_complete_frame() {
    let protocol = a_client_protocol();
    let mut truncated = unreliable_delivery_bytes();
    truncated.pop();
    let mut coalesced = unreliable_delivery_bytes();
    coalesced.extend_from_slice(&unreliable_delivery_bytes());

    let incomplete = protocol.decode_unreliable_delivery(&truncated);
    let trailing = protocol.decode_unreliable_delivery(&coalesced);

    assert_eq!(
        (incomplete, trailing),
        (
            Err(ProtocolError::IncompleteFrame),
            Err(ProtocolError::TrailingBytes)
        )
    );
}

#[test]
fn an_unreliable_delivery_respects_the_configured_frame_limit() {
    let bytes = unreliable_delivery_bytes();
    let length = bytes.len();
    let maximum = length - 1;
    let protocol = ClientProtocol::new(FrameCodec::new(NonZeroUsize::new(maximum).unwrap()));

    let result = protocol.decode_unreliable_delivery(&bytes);

    assert_eq!(
        result,
        Err(ProtocolError::Decode(DecodeError::FrameTooLarge {
            length,
            maximum
        }))
    );
}
