use crate::fixtures::client_protocol::encoded_frame;
use crate::fixtures::server_protocol::a_server_protocol;
use crate::fixtures::*;
use protocol::{DecodeError, Packet, Reliability, RequestId, ServerProtocolError};

#[test]
fn an_unreliable_publication_borrows_its_datagram_payload() {
    let expected = a_publish()
        .with_reliability(Reliability::Unreliable)
        .build();
    let bytes = unreliable_publication_datagram_bytes();

    let publication = a_server_protocol()
        .build()
        .decode_unreliable_publication(&bytes)
        .unwrap();

    assert_eq!(
        (publication, publication.payload.as_ptr_range()),
        (
            expected,
            bytes[bytes.len() - expected.payload.len()..].as_ptr_range()
        )
    );
}

#[test]
fn a_publication_datagram_cannot_claim_reliable_delivery() {
    let bytes = encoded_frame(a_frame().with_request_id(RequestId::UNSOLICITED).build());

    let result = a_server_protocol()
        .build()
        .decode_unreliable_publication(&bytes);

    assert_eq!(result, Err(ServerProtocolError::UnexpectedReliability));
}

#[test]
fn publication_datagrams_require_the_unsolicited_identifier_and_publish_packet() {
    let protocol = a_server_protocol().build();
    let cases = [
        (
            encoded_frame(
                a_frame()
                    .with_request_id(RequestId::UNSOLICITED)
                    .with_packet(Packet::PublishAccepted)
                    .build(),
            ),
            ServerProtocolError::UnexpectedPacket,
        ),
        (
            unreliable_publish_bytes(),
            ServerProtocolError::UnexpectedRequestId {
                expected: RequestId::UNSOLICITED,
                received: a_frame().build().request_id,
            },
        ),
    ];

    for (bytes, expected) in cases {
        let result = protocol.decode_unreliable_publication(&bytes);

        assert_eq!(result, Err(expected));
    }
}

#[test]
fn every_truncated_publication_datagram_is_rejected() {
    let protocol = a_server_protocol().build();
    let bytes = unreliable_publication_datagram_bytes();

    for length in 0..bytes.len() {
        let result = protocol.decode_unreliable_publication(&bytes[..length]);

        assert_eq!(
            result,
            Err(ServerProtocolError::IncompleteFrame),
            "{length} bytes"
        );
    }
}

#[test]
fn a_publication_datagram_cannot_contain_trailing_bytes_or_another_frame() {
    let protocol = a_server_protocol().build();

    for suffix in [vec![0], unreliable_publication_datagram_bytes()] {
        let mut bytes = unreliable_publication_datagram_bytes();
        bytes.extend_from_slice(&suffix);

        let result = protocol.decode_unreliable_publication(&bytes);

        assert_eq!(result, Err(ServerProtocolError::TrailingBytes));
    }
}

#[test]
fn publication_datagrams_preserve_the_configured_frame_limit() {
    let bytes = unreliable_publication_datagram_bytes();
    let length = bytes.len();
    let maximum = length - 1;
    let protocol = a_server_protocol()
        .with_maximum_frame_bytes(maximum)
        .build();

    let result = protocol.decode_unreliable_publication(&bytes);

    assert_eq!(
        result,
        Err(ServerProtocolError::Decode(DecodeError::FrameTooLarge {
            length,
            maximum,
        }))
    );
}
