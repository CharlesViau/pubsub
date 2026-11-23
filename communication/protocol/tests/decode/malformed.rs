use crate::fixtures::*;
use protocol::{DecodeError, FrameCodec};

#[test]
fn the_previous_protocol_version_is_rejected_explicitly() {
    let bytes = an_encoded_frame()
        .with_version(PREVIOUS_PROTOCOL_VERSION)
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::UnsupportedVersion(PREVIOUS_PROTOCOL_VERSION))
    );
}

#[test]
fn an_empty_body_is_rejected_from_the_length_prefix() {
    let prefix = an_encoded_frame().without_body().build();

    let result = FrameCodec::default().decode(&prefix);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn complete_frames_with_truncated_messages_are_rejected() {
    let codec = FrameCodec::default();
    let frames = frames_with_truncated_publications();

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(results.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    )));
}

#[test]
fn accepted_response_with_extra_body_bytes_has_an_invalid_length() {
    let bytes = an_encoded_publish_acceptance()
        .with_extra_body_byte()
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn rejected_response_without_a_reason_has_an_incomplete_message() {
    let bytes = an_encoded_publish_rejection()
        .without_rejection_reason()
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    );
}

#[test]
fn rejected_response_with_extra_body_bytes_has_an_invalid_length() {
    let bytes = an_encoded_publish_rejection()
        .with_extra_body_byte()
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn unsupported_protocol_version_is_reported() {
    let bytes = an_encoded_frame()
        .with_version(UNSUPPORTED_PROTOCOL_VERSION)
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::UnsupportedVersion(
            UNSUPPORTED_PROTOCOL_VERSION
        ))
    );
}

#[test]
fn legacy_protocol_frames_are_rejected() {
    let bytes = legacy_publish_bytes();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn unknown_packet_kind_is_reported() {
    let bytes = an_encoded_frame().with_unknown_packet_kind().build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
    );
}

#[test]
fn unknown_reliability_is_reported() {
    let bytes = an_encoded_frame().with_unknown_reliability().build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
    );
}

#[test]
fn unknown_rejection_reason_is_reported() {
    let bytes = an_encoded_publish_rejection()
        .with_unknown_rejection()
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
    );
}

#[test]
fn bytes_after_a_publication_payload_have_an_invalid_length() {
    let bytes = an_encoded_frame().with_extra_body_byte().build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn a_payload_cannot_borrow_bytes_from_the_following_frame() {
    let bytes = an_encoded_frame()
        .with_payload_length_beyond_frame()
        .with_suffix(&publish_accepted_bytes())
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    );
}

#[test]
fn an_overflowing_identifier_varint_is_reported() {
    let bytes = overflowing_request_id_bytes();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeBadVarint
        ))
    );
}
