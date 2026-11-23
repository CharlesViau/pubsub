use crate::fixtures::client_protocol::*;
use crate::fixtures::*;
use protocol::{DecodeError, ProtocolError, ReplyKind};

#[test]
fn incomplete_reply_and_delivery_frames_are_rejected() {
    let protocol = a_client_protocol();
    let bytes = an_encoded_frame().prefix_only().build();

    let reply = protocol.decode_reply(&bytes, a_request_id(), ReplyKind::Publication);
    let delivery = protocol.decode_reliable_delivery(&bytes);

    assert_eq!(
        (reply, delivery),
        (
            Err(ProtocolError::IncompleteFrame),
            Err(ProtocolError::IncompleteFrame)
        )
    );
}

#[test]
fn trailing_bytes_take_precedence_over_identifier_and_packet_checks() {
    let protocol = a_client_protocol();
    let bytes = an_encoded_frame()
        .with_suffix(&publish_accepted_bytes())
        .build();

    let reply = protocol.decode_reply(&bytes, another_request_id(), ReplyKind::Publication);
    let delivery = protocol.decode_reliable_delivery(&bytes);

    assert_eq!(
        (reply, delivery),
        (
            Err(ProtocolError::TrailingBytes),
            Err(ProtocolError::TrailingBytes)
        )
    );
}

#[test]
fn decode_errors_take_precedence_over_trailing_bytes_and_reply_validation() {
    let protocol = a_client_protocol();
    let bytes = an_encoded_frame()
        .with_version(UNSUPPORTED_PROTOCOL_VERSION)
        .with_suffix(&publish_accepted_bytes())
        .build();
    let expected = ProtocolError::Decode(DecodeError::UnsupportedVersion(
        UNSUPPORTED_PROTOCOL_VERSION,
    ));

    let reply = protocol.decode_reply(&bytes, another_request_id(), ReplyKind::Publication);
    let delivery = protocol.decode_reliable_delivery(&bytes);

    assert_eq!((reply, delivery), (Err(expected.clone()), Err(expected)));
}
