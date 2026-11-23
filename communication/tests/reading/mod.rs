use crate::quic::ReadFrameError;
use crate::tests::fixtures::*;
use protocol::{DecodeError, FrameCodec};
use std::num::NonZeroUsize;

#[tokio::test]
async fn coalesced_frames_are_returned_once_each_before_the_stream_finishes() {
    let next_frame = a_second_encoded_delivery();
    let mut exchange = a_buffered_frame_exchange()
        .with_suffix(&next_frame)
        .build()
        .await;

    let first = exchange.read().await.unwrap();
    let second = exchange.read().await.unwrap();
    let finished = exchange.read().await.unwrap();
    exchange.close().await;

    assert_eq!(first, Some(an_encoded_delivery()));
    assert_eq!(second, Some(next_frame));
    assert_eq!(finished, None);
}

#[tokio::test]
async fn an_oversized_following_frame_does_not_hide_a_complete_valid_frame() {
    let maximum = an_encoded_delivery().len();
    let mut exchange = a_buffered_frame_exchange()
        .with_suffix(&OVERSIZED_EXTENDED_PREFIX)
        .with_codec(FrameCodec::new(NonZeroUsize::new(maximum).unwrap()))
        .build()
        .await;

    let first = exchange.read().await.unwrap();
    let next = exchange.read().await;
    exchange.close().await;

    assert_eq!(first, Some(an_encoded_delivery()));
    assert!(
        matches!(next, Err(ReadFrameError::Decode(error)) if error == DecodeError::FrameTooLarge { length: MAX_EXTENDED_FRAME_BYTES, maximum }.into())
    );
}

#[tokio::test]
async fn an_extended_frame_and_a_following_compact_frame_are_returned_once_each() {
    let frame = an_extended_delivery();
    let next_frame = a_second_encoded_delivery();
    let mut exchange = a_buffered_frame_exchange()
        .with_frame(&frame)
        .with_suffix(&next_frame)
        .with_codec(FrameCodec::new(NonZeroUsize::new(frame.len()).unwrap()))
        .build()
        .await;

    let first = exchange.read().await.unwrap();
    let second = exchange.read().await.unwrap();
    let finished = exchange.read().await.unwrap();
    exchange.close().await;

    assert_eq!(first, Some(frame));
    assert_eq!(second, Some(next_frame));
    assert_eq!(finished, None);
}

#[tokio::test]
async fn cancelling_an_extended_prefix_read_preserves_progress_before_length_validation() {
    let prefix_split = EXTENDED_PREFIX_BYTES - 1;
    let mut exchange = a_partial_frame_exchange(&FIRST_EXTENDED_PREFIX).await;

    exchange
        .cancel_read_after(&FIRST_EXTENDED_PREFIX[INITIAL_FRAGMENT_BYTES..prefix_split])
        .await;
    let result = exchange
        .complete_frame_result(&FIRST_EXTENDED_PREFIX[prefix_split..])
        .await;
    exchange.close().await;

    assert!(matches!(
        result,
        Err(ReadFrameError::Decode(error))
            if error == DecodeError::FrameTooLarge { length: FIRST_EXTENDED_FRAME_BYTES, maximum: protocol::DEFAULT_MAX_FRAME_LENGTH }.into()
    ));
}

#[tokio::test]
async fn a_noncanonical_extended_prefix_is_rejected_before_reading_its_body() {
    let mut exchange = a_buffered_frame_exchange()
        .with_frame(&NONCANONICAL_EXTENDED_PREFIX)
        .build()
        .await;

    let result = exchange.read().await;
    exchange.close().await;

    assert!(matches!(
        result,
        Err(ReadFrameError::Decode(error)) if error == DecodeError::InvalidLength.into()
    ));
}

#[tokio::test]
async fn an_incomplete_extended_prefix_reports_the_full_required_prefix_width() {
    let received_bytes = EXTENDED_PREFIX_BYTES - 1;
    let mut exchange = a_buffered_frame_exchange()
        .with_frame(&FIRST_EXTENDED_PREFIX[..received_bytes])
        .build()
        .await;

    let result = exchange.read().await;
    exchange.close().await;

    assert!(matches!(result,
        Err(ReadFrameError::Truncated { received, expected })
            if received == received_bytes && expected == EXTENDED_PREFIX_BYTES
    ));
}

#[tokio::test]
async fn a_truncated_following_frame_reports_only_its_own_received_bytes() {
    let next_frame = a_second_encoded_delivery();
    let received_bytes = next_frame.len() - 1;
    let mut exchange = a_buffered_frame_exchange()
        .with_suffix(&next_frame[..received_bytes])
        .build()
        .await;

    let first = exchange.read().await.unwrap();
    let next = exchange.read().await;
    exchange.close().await;

    assert_eq!(first, Some(an_encoded_delivery()));
    assert!(
        matches!(next, Err(ReadFrameError::Truncated { received, expected }) if received == received_bytes && expected == next_frame.len())
    );
}
