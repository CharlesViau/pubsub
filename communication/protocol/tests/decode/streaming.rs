use crate::fixtures::*;
use protocol::{DecodeError, DecodedFrame, FrameCodec, Packet};
use std::num::NonZeroUsize;

#[test]
fn a_complete_prefix_reports_the_frame_length_before_the_body_arrives() {
    let bytes = reliable_publish_bytes();

    let length = FrameCodec::default().declared_frame_length(&bytes[..SHORT_PREFIX_BYTES]);

    assert_eq!(length, Ok(Some(bytes.len())));
}

#[test]
fn every_incomplete_length_prefix_waits_for_more_bytes() {
    let bytes = reliable_publish_bytes();
    let codec = FrameCodec::default();

    let lengths: Vec<_> = (0..SHORT_PREFIX_BYTES)
        .map(|length| codec.declared_frame_length(&bytes[..length]))
        .collect();

    assert!(lengths.iter().all(|length| matches!(length, Ok(None))));
}

#[test]
fn length_inspection_rejects_an_oversized_frame_without_its_body() {
    let bytes = reliable_publish_bytes();
    let length = bytes.len();
    let maximum = length - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());

    let result = codec.declared_frame_length(&bytes[..SHORT_PREFIX_BYTES]);

    assert_eq!(result, Err(DecodeError::FrameTooLarge { length, maximum }));
}

#[test]
fn every_truncated_valid_frame_waits_for_more_bytes() {
    let codec = FrameCodec::default();
    let frames = [
        reliable_publish_bytes(),
        unreliable_publish_bytes(),
        publish_accepted_bytes(),
        publish_topic_not_registered_bytes(),
        publish_topic_queue_full_bytes(),
    ];

    let results: Vec<_> = frames
        .iter()
        .flat_map(|bytes| (0..bytes.len()).map(|length| codec.decode(&bytes[..length])))
        .collect();

    assert!(results.iter().all(|result| matches!(result, Ok(None))));
}

#[test]
fn concatenated_frames_are_consumed_separately_with_per_frame_limits() {
    let codec = FrameCodec::new(NonZeroUsize::new(reliable_publish_bytes().len()).unwrap());
    let bytes = an_encoded_frame()
        .with_suffix(&publish_accepted_bytes())
        .build();

    let first = codec.decode(&bytes).unwrap().unwrap();
    let second = codec.decode(&bytes[first.consumed..]).unwrap().unwrap();

    assert_eq!(
        [first, second],
        [
            DecodedFrame {
                frame: a_frame().build(),
                consumed: reliable_publish_bytes().len()
            },
            DecodedFrame {
                frame: a_frame().with_packet(Packet::PublishAccepted).build(),
                consumed: publish_accepted_bytes().len()
            },
        ]
    );
}

#[test]
fn a_complete_frame_is_decoded_before_a_malformed_following_prefix() {
    let bytes = an_encoded_frame()
        .with_suffix(&largest_length_prefix())
        .build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(
        decoded,
        DecodedFrame {
            frame: a_frame().build(),
            consumed: reliable_publish_bytes().len()
        }
    );
}

#[test]
fn an_oversized_frame_is_rejected_before_its_body_arrives() {
    let length = reliable_publish_bytes().len();
    let maximum = length - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
    let prefix = an_encoded_frame().prefix_only().build();

    let result = codec.decode(&prefix);

    assert_eq!(result, Err(DecodeError::FrameTooLarge { length, maximum }));
}

#[test]
fn the_largest_length_prefix_is_rejected_without_allocating_its_body() {
    let codec = FrameCodec::default();
    let prefix = largest_length_prefix();
    let expected = (u32::MAX as usize)
        .checked_add(EXTENDED_PREFIX_BYTES)
        .map_or(DecodeError::LengthOverflow, |length| {
            DecodeError::FrameTooLarge {
                length,
                maximum: EXPECTED_DEFAULT_MAX_FRAME_LENGTH,
            }
        });

    let result = codec.decode(&prefix);

    assert_eq!(result, Err(expected));
}

#[test]
fn decoding_accepts_a_frame_exactly_at_the_total_length_limit() {
    let bytes = reliable_publish_bytes();
    let codec = FrameCodec::new(NonZeroUsize::new(bytes.len()).unwrap());

    let decoded = codec.decode(&bytes).unwrap().unwrap();

    assert_eq!(decoded.frame, a_frame().build());
}

#[test]
fn decoding_counts_the_prefix_toward_the_total_length_limit() {
    let bytes = reliable_publish_bytes();
    let length = bytes.len();
    let maximum = length - SHORT_PREFIX_BYTES;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());

    let result = codec.decode(&bytes);

    assert_eq!(result, Err(DecodeError::FrameTooLarge { length, maximum }));
}
