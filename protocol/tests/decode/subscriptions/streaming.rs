use crate::fixtures::*;
use protocol::{DecodedFrame, FrameCodec, Packet};
use std::num::NonZeroUsize;

#[test]
fn every_truncated_subscription_frame_waits_for_more_bytes() {
    let codec = FrameCodec::default();
    let frames = subscription_frame_bytes();

    let results: Vec<_> = frames
        .iter()
        .flat_map(|bytes| (0..bytes.len()).map(|length| codec.decode(&bytes[..length])))
        .collect();

    assert!(results.iter().all(|result| matches!(result, Ok(None))));
}

#[test]
fn subscription_requests_are_consumed_separately_with_per_frame_limits() {
    let codec = FrameCodec::new(NonZeroUsize::new(subscribe_bytes().len()).unwrap());
    let bytes = an_encoded_subscription()
        .with_suffix(&unsubscribe_bytes())
        .build();

    let first = codec.decode(&bytes).unwrap().unwrap();
    let second = codec.decode(&bytes[first.consumed..]).unwrap().unwrap();

    assert_eq!(
        [first, second],
        [
            DecodedFrame {
                frame: a_frame()
                    .with_packet(Packet::Subscribe(a_topic_id()))
                    .build(),
                consumed: subscribe_bytes().len(),
            },
            DecodedFrame {
                frame: a_frame()
                    .with_packet(Packet::Unsubscribe(a_topic_id()))
                    .build(),
                consumed: unsubscribe_bytes().len(),
            },
        ]
    );
}
