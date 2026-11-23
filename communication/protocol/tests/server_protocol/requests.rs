use crate::fixtures::client_protocol::encoded_frame;
use crate::fixtures::server_protocol::*;
use crate::fixtures::*;
use protocol::{DecodeError, DecodedFrame, Packet, RequestId, ServerProtocol, ServerProtocolError};

#[test]
fn application_requests_preserve_their_identifiers_and_content() {
    let protocol = a_server_protocol().build();

    for packet in application_requests() {
        let frame = a_frame().with_packet(packet).build();
        let bytes = encoded_frame(frame);

        let decoded = protocol.decode_request(&bytes);

        assert_eq!(
            decoded,
            Ok(Some(DecodedFrame {
                frame,
                consumed: bytes.len(),
            })),
            "{packet:?}"
        );
    }
}

#[test]
fn replies_deliveries_and_authentication_are_not_application_requests() {
    let protocol = a_server_protocol().build();

    for packet in packets_outside_application_requests() {
        let bytes = encoded_frame(a_frame().with_packet(packet).build());

        let decoded = protocol.decode_request(&bytes);

        assert_eq!(
            decoded,
            Err(ServerProtocolError::UnexpectedPacket),
            "{packet:?}"
        );
    }
}

#[test]
fn an_incomplete_request_waits_for_the_remaining_bytes() {
    let protocol = a_server_protocol().build();
    let mut bytes = reliable_publish_bytes();
    bytes.pop();

    let decoded = protocol.decode_request(&bytes);

    assert_eq!(decoded, Ok(None));
}

#[test]
fn only_the_first_coalesced_request_is_consumed_and_its_payload_remains_borrowed() {
    let protocol = a_server_protocol().build();
    let frame = a_frame().with_request_id(RequestId::UNSOLICITED).build();
    let mut bytes = encoded_frame(frame);
    let first_length = bytes.len();
    bytes.extend_from_slice(&reliable_publish_bytes());

    let decoded = protocol.decode_request(&bytes).unwrap().unwrap();
    let Packet::Publish(message) = decoded.frame.packet else {
        panic!("expected a publication");
    };
    let payload = &bytes[first_length - message.payload.len()..first_length];

    assert_eq!(
        (
            decoded.frame,
            decoded.consumed,
            std::ptr::eq(message.payload, payload)
        ),
        (frame, first_length, true)
    );
}

#[test]
fn oversized_requests_preserve_the_configured_decoding_error() {
    let bytes = reliable_publish_bytes();
    let length = bytes.len();
    let maximum = length - 1;
    let protocol = a_server_protocol()
        .with_maximum_frame_bytes(maximum)
        .build();

    let decoded = protocol.decode_request(&bytes);

    assert_eq!(
        decoded,
        Err(ServerProtocolError::Decode(DecodeError::FrameTooLarge {
            length,
            maximum,
        }))
    );
}
