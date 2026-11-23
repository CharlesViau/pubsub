use crate::fixtures::*;
use protocol::{EncodeError, Frame, FrameCodec, Reliability};
use std::num::NonZeroUsize;

#[test]
fn a_reliable_delivery_matches_the_unsolicited_wire_format() {
    let codec = FrameCodec::new(NonZeroUsize::new(reliable_delivery_bytes().len()).unwrap());
    let mut encoded = Vec::new();

    codec
        .encode_into(Frame::delivery(a_delivery().build()), &mut encoded)
        .unwrap();

    assert_eq!(encoded, reliable_delivery_bytes());
}

#[test]
fn an_unreliable_delivery_matches_its_wire_format() {
    let frame = Frame::delivery(
        a_delivery()
            .with_reliability(Reliability::Unreliable)
            .build(),
    );
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, unreliable_delivery_bytes());
}

#[test]
fn an_empty_delivery_matches_its_wire_format() {
    let frame = Frame::delivery(a_delivery().with_payload(&[]).build());
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, empty_delivery_bytes());
}

#[test]
fn an_oversized_delivery_preserves_existing_output() {
    let length = reliable_delivery_bytes().len();
    let maximum = length - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
    let mut encoded = subscribe_accepted_bytes();

    let result = codec.encode_into(Frame::delivery(a_delivery().build()), &mut encoded);

    assert_eq!(result, Err(EncodeError::FrameTooLarge { length, maximum }));
    assert_eq!(encoded, subscribe_accepted_bytes());
}
