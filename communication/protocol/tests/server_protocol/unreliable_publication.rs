use crate::fixtures::server_protocol::a_server_protocol;
use crate::fixtures::*;
use protocol::{DecodeError, Packet, Reliability, ServerProtocolError};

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
            bytes[PUBLICATION_DATAGRAM_FIELD_BYTES..].as_ptr_range()
        )
    );
}

#[test]
fn a_datagram_may_carry_a_direct_message_which_is_not_a_publication() {
    let protocol = a_server_protocol().build();
    let (message, bytes) = a_direct_message_datagram();

    let as_a_request = protocol.decode_unreliable_request(&bytes);
    let as_a_publication = protocol.decode_unreliable_publication(&bytes);

    assert_eq!(
        (as_a_request, as_a_publication),
        (
            Ok(Packet::SendToClient(message)),
            Err(ServerProtocolError::UnexpectedPacket)
        )
    );
}

#[test]
fn a_client_datagram_of_an_unknown_kind_is_rejected() {
    let protocol = a_server_protocol().build();

    for kind in UNKNOWN_DATAGRAM_KINDS {
        let mut bytes = unreliable_publication_datagram_bytes();
        bytes[0] = kind;

        let result = protocol.decode_unreliable_request(&bytes);

        assert!(
            matches!(
                result,
                Err(ServerProtocolError::Decode(DecodeError::InvalidMessage(_)))
            ),
            "kind {kind}"
        );
    }
}

#[test]
fn a_publication_datagram_cut_inside_its_fields_is_rejected() {
    let protocol = a_server_protocol().build();
    let bytes = unreliable_publication_datagram_bytes();

    for length in 0..PUBLICATION_DATAGRAM_FIELD_BYTES {
        let result = protocol.decode_unreliable_publication(&bytes[..length]);

        assert!(
            matches!(
                result,
                Err(ServerProtocolError::Decode(DecodeError::InvalidMessage(_)))
            ),
            "{length} bytes"
        );
    }
}

#[test]
fn the_payload_is_everything_after_the_fields_even_nothing() {
    let protocol = a_server_protocol().build();
    let complete = unreliable_publication_datagram_bytes();
    let fields_only = &complete[..PUBLICATION_DATAGRAM_FIELD_BYTES];
    let mut longer = complete.clone();
    longer.extend_from_slice(b" and more");

    let payloads = [fields_only, &complete, &longer].map(|bytes| {
        protocol
            .decode_unreliable_publication(bytes)
            .map(|publication| publication.payload)
    });

    assert_eq!(
        payloads,
        [
            Ok(b"".as_slice()),
            Ok(b"first".as_slice()),
            Ok(b"first and more".as_slice())
        ]
    );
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
