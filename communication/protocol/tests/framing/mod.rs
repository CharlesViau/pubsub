use crate::fixtures::*;
use protocol::{DecodeError, EncodeError, FrameCodec, Packet};
use std::num::NonZeroUsize;

#[test]
fn a_partial_escape_reports_the_required_prefix_width() {
    let codec = FrameCodec::default();

    let widths: Vec<_> = (0..=EXTENDED_PREFIX_BYTES)
        .map(|length| codec.required_prefix_length(&FIRST_EXTENDED_PREFIX[..length]))
        .collect();

    assert_eq!(widths, [2, 2, 6, 6, 6, 6, 6]);
}

#[test]
fn ordinary_frames_keep_the_short_prefix_width_as_more_bytes_arrive() {
    let codec = FrameCodec::default();
    let bytes = reliable_publish_bytes();

    let widths: Vec<_> = (0..=EXTENDED_PREFIX_BYTES)
        .map(|length| codec.required_prefix_length(&bytes[..length]))
        .collect();

    assert_eq!(widths, [SHORT_PREFIX_BYTES; EXTENDED_PREFIX_BYTES + 1]);
}

#[test]
fn the_escape_prefix_preserves_the_first_extended_body_length() {
    let length = FIRST_EXTENDED_BODY_LENGTH + FIRST_EXTENDED_PREFIX.len();
    let codec = FrameCodec::new(NonZeroUsize::new(length).unwrap());

    let declared = codec.declared_frame_length(&FIRST_EXTENDED_PREFIX);

    assert_eq!(declared, Ok(Some(length)));
}

#[test]
fn an_extended_length_below_the_escape_boundary_is_rejected() {
    let prefix = [0xff, 0xff, 0, 0, 0xff, 0xfe];

    let result = FrameCodec::default().declared_frame_length(&prefix);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn every_partial_extended_prefix_waits_for_its_remaining_bytes() {
    let codec = FrameCodec::default();

    let lengths: Vec<_> = (0..EXTENDED_PREFIX_BYTES)
        .map(|length| codec.declared_frame_length(&FIRST_EXTENDED_PREFIX[..length]))
        .collect();

    assert!(lengths.iter().all(|length| matches!(length, Ok(None))));
}

#[test]
fn the_first_extended_publication_matches_independent_wire_bytes() {
    let codec = FrameCodec::new(NonZeroUsize::new(FIRST_EXTENDED_FRAME_LENGTH).unwrap());
    let payload = a_first_extended_payload();
    let frame = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&payload).build()))
        .build();
    let expected = first_extended_publication_bytes();
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();

    assert!(
        encoded == expected,
        "the extended frame differs from its independent golden bytes"
    );
}

#[test]
fn the_first_extended_publication_decodes_from_independent_wire_bytes() {
    let codec = FrameCodec::new(NonZeroUsize::new(FIRST_EXTENDED_FRAME_LENGTH).unwrap());
    let bytes = first_extended_publication_bytes();
    let payload = a_first_extended_payload();
    let expected = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&payload).build()))
        .build();

    let decoded = codec.decode(&bytes).unwrap().unwrap();

    assert!(
        decoded.frame == expected,
        "the extended frame's identifiers or payload differ"
    );
    assert_eq!(decoded.consumed, FIRST_EXTENDED_FRAME_LENGTH);
}

#[test]
fn an_extended_frame_over_the_total_limit_is_rejected_from_its_prefix() {
    let codec = FrameCodec::default();

    let result = codec.decode(&FIRST_EXTENDED_PREFIX);

    assert_eq!(
        result,
        Err(DecodeError::FrameTooLarge {
            length: FIRST_EXTENDED_FRAME_LENGTH,
            maximum: EXPECTED_DEFAULT_MAX_FRAME_LENGTH,
        })
    );
}

#[test]
fn rejecting_an_extended_frame_preserves_preexisting_output() {
    let maximum = FIRST_EXTENDED_FRAME_LENGTH - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
    let payload = a_first_extended_payload();
    let frame = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&payload).build()))
        .build();
    let mut encoded = publish_accepted_bytes();

    let result = codec.encode_into(frame, &mut encoded);

    assert_eq!(
        result,
        Err(EncodeError::FrameTooLarge {
            length: FIRST_EXTENDED_FRAME_LENGTH,
            maximum,
        })
    );
    assert_eq!(encoded, publish_accepted_bytes());
}

#[test]
fn an_extended_frame_leaves_the_following_short_frame_for_the_next_decode() {
    let codec = FrameCodec::new(NonZeroUsize::new(FIRST_EXTENDED_FRAME_LENGTH).unwrap());
    let mut bytes = first_extended_publication_bytes();
    bytes.extend_from_slice(&publish_accepted_bytes());

    let first = codec.decode(&bytes).unwrap().unwrap();
    let next = codec.decode(&bytes[first.consumed..]).unwrap().unwrap();

    assert_eq!(first.consumed, FIRST_EXTENDED_FRAME_LENGTH);
    assert_eq!(
        next.frame,
        a_frame().with_packet(Packet::PublishAccepted).build()
    );
    assert_eq!(first.consumed + next.consumed, bytes.len());
}
