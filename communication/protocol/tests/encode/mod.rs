use crate::fixtures::*;
use protocol::{EncodeError, FrameCodec, Packet, Reliability};
use std::num::NonZeroUsize;

#[test]
fn publication_rejections_preserve_existing_tags_and_append_permission_reasons() {
    let cases = publication_rejections();
    let encoded = cases.each_ref().map(|(packet, _)| {
        let mut bytes = Vec::new();
        FrameCodec::default()
            .encode_into(a_frame().with_packet(*packet).build(), &mut bytes)
            .unwrap();
        bytes
    });

    assert_eq!(encoded, cases.map(|(_, bytes)| bytes));
}

#[test]
fn a_busy_subscription_response_has_a_distinct_reason_code() {
    let frame = a_frame()
        .with_packet(Packet::SubscribeRejected(
            protocol::SubscriptionRejection::BrokerBusy,
        ))
        .build();
    let mut encoded = Vec::new();
    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();
    assert_eq!(encoded, subscribe_broker_busy_bytes());
}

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

    assert_eq!(encoded, publish_accepted_bytes());
}

#[test]
fn encoding_appends_a_frame_without_replacing_existing_bytes() {
    let codec = FrameCodec::new(NonZeroUsize::new(reliable_publish_bytes().len()).unwrap());
    let mut encoded = publish_accepted_bytes();
    let mut expected = publish_accepted_bytes();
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
    let mut encoded = publish_accepted_bytes();

    let _rejected = codec.encode_into(a_frame().build(), &mut encoded);

    assert_eq!(encoded, publish_accepted_bytes());
}

#[test]
fn the_default_maximum_is_sixty_four_kibibytes_including_the_prefix() {
    let codec = FrameCodec::default();

    let maximum = codec.max_frame_length();

    assert_eq!(maximum, EXPECTED_DEFAULT_MAX_FRAME_LENGTH);
}

#[test]
fn the_largest_short_publication_matches_independent_wire_bytes() {
    let payload = a_maximum_payload();
    let frame = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&payload).build()))
        .build();
    let expected = last_short_publication_bytes();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert!(
        encoded == expected,
        "the short frame differs from its independent golden bytes"
    );
}
mod delivery;
mod subscriptions;
