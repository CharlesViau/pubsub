use crate::fixtures::*;
use protocol::{DecodeError, DecodedFrame, Frame, FrameCodec, Packet};
use std::num::NonZeroUsize;

#[test]
fn every_truncated_valid_delivery_waits_for_more_bytes() {
    let codec = FrameCodec::default();
    let frames = [
        reliable_delivery_bytes(),
        unreliable_delivery_bytes(),
        empty_delivery_bytes(),
    ];

    let results: Vec<_> = frames
        .iter()
        .flat_map(|bytes| (0..bytes.len()).map(|length| codec.decode(&bytes[..length])))
        .collect();

    assert!(results.iter().all(|result| matches!(result, Ok(None))));
}

#[test]
fn a_delivery_and_response_are_consumed_separately_with_per_frame_limits() {
    let codec = FrameCodec::new(NonZeroUsize::new(reliable_delivery_bytes().len()).unwrap());
    let bytes = an_encoded_delivery()
        .with_suffix(&subscribe_accepted_bytes())
        .build();

    let first = codec.decode(&bytes).unwrap().unwrap();
    let second = codec.decode(&bytes[first.consumed..]).unwrap().unwrap();

    assert_eq!(
        [first, second],
        [
            DecodedFrame {
                frame: Frame::delivery(a_delivery().build()),
                consumed: reliable_delivery_bytes().len(),
            },
            DecodedFrame {
                frame: a_frame().with_packet(Packet::SubscribeAccepted).build(),
                consumed: subscribe_accepted_bytes().len(),
            },
        ]
    );
}

#[test]
fn an_oversized_delivery_is_rejected_from_its_prefix() {
    let length = reliable_delivery_bytes().len();
    let maximum = length - 1;
    let codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
    let bytes = an_encoded_delivery().prefix_only().build();

    let result = codec.decode(&bytes);

    assert_eq!(result, Err(DecodeError::FrameTooLarge { length, maximum }));
}
