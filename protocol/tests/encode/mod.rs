use crate::fixtures::*;
use protocol::{EncodeError, FrameCodec, Packet, PublishRejection, Reliability};
use std::num::NonZeroUsize;

#[test]
fn reliable_publication_matches_the_wire_format() {
    let codec = FrameCodec::default();
    let mut encoded = Vec::new();

    codec.encode_into(a_frame().build(), &mut encoded).unwrap();

    assert_eq!(encoded, reliable_publish_bytes());
}

#[test]
fn unreliable_publication_uses_the_unreliable_wire_tag() {
    let frame = a_frame()
        .with_packet(Packet::Publish(
            a_publish()
                .with_reliability(Reliability::Unreliable)
                .build(),
        ))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, unreliable_publish_bytes());
}

#[test]
fn accepted_response_matches_the_wire_format() {
    let frame = a_frame().with_packet(Packet::PublishAccepted).build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, accepted_bytes());
}

#[test]
fn unknown_topic_rejection_matches_the_wire_format() {
    let frame = a_frame()
        .with_packet(Packet::PublishRejected(
            PublishRejection::TopicNotRegistered,
        ))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, unregistered_topic_bytes());
}

#[test]
fn full_topic_rejection_matches_the_wire_format() {
    let frame = a_frame()
        .with_packet(Packet::PublishRejected(PublishRejection::TopicQueueFull))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, full_topic_bytes());
}

#[test]
fn encoding_appends_a_frame_without_replacing_existing_bytes() {
    let codec = FrameCodec::new(NonZeroUsize::new(reliable_publish_bytes().len()).unwrap());
    let mut encoded = accepted_bytes();
    let mut expected = accepted_bytes();
    expected.extend_from_slice(&reliable_publish_bytes());

    codec.encode_into(a_frame().build(), &mut encoded).unwrap();

    assert_eq!(encoded, expected);
}

#[test]
fn encoding_accepts_a_frame_exactly_at_the_total_length_limit() {
    let expected = reliable_publish_bytes();
    let codec = FrameCodec::new(NonZeroUsize::new(expected.len()).unwrap());
    let mut encoded = Vec::new();

    codec.encode_into(a_frame().build(), &mut encoded).unwrap();

    assert_eq!(encoded, expected);
}

#[test]
fn encoding_rejects_a_frame_one_byte_above_the_total_length_limit() {
    let length = reliable_publish_bytes().len();
    let maximum = length - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
    let mut encoded = Vec::new();

    let result = codec.encode_into(a_frame().build(), &mut encoded);

    assert_eq!(result, Err(EncodeError::FrameTooLarge { length, maximum }));
}

#[test]
fn encoding_rejection_leaves_existing_output_unchanged() {
    let maximum = reliable_publish_bytes().len() - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
    let mut encoded = accepted_bytes();

    let _rejected = codec.encode_into(a_frame().build(), &mut encoded);

    assert_eq!(encoded, accepted_bytes());
}

#[test]
fn the_default_maximum_is_sixty_four_kibibytes_including_the_prefix() {
    let codec = FrameCodec::default();

    let maximum = codec.max_frame_length();

    assert_eq!(maximum, EXPECTED_DEFAULT_MAX_FRAME_LENGTH);
}
mod delivery;
mod subscriptions;
