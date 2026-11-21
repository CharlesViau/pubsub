use crate::fixtures::*;
use protocol::{DecodeError, FrameCodec};

#[test]
fn subscription_requests_without_a_topic_id_are_incomplete_messages() {
    let codec = FrameCodec::default();
    let frames = [an_encoded_subscription(), an_encoded_unsubscription()]
        .map(|frame| frame.without_topic_id().build());

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(results.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    )));
}

#[test]
fn truncated_subscription_topic_varints_are_incomplete_messages() {
    let codec = FrameCodec::default();
    let frames = [an_encoded_subscription(), an_encoded_unsubscription()]
        .map(|frame| frame.with_truncated_topic_id().build());

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(results.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    )));
}

#[test]
fn subscription_rejections_without_a_reason_are_incomplete_messages() {
    let codec = FrameCodec::default();
    let frames = [
        an_encoded_subscription_rejection(),
        an_encoded_unsubscription_rejection(),
    ]
    .map(|frame| frame.without_rejection_reason().build());

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(results.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    )));
}

#[test]
fn unknown_subscription_rejection_reasons_are_rejected() {
    let codec = FrameCodec::default();
    let frames = [
        an_encoded_subscription_rejection(),
        an_encoded_unsubscription_rejection(),
    ]
    .map(|frame| frame.with_unknown_subscription_rejection().build());

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(results.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
    )));
}

#[test]
fn subscription_frames_with_trailing_body_bytes_have_an_invalid_length() {
    let codec = FrameCodec::default();
    let frames = encoded_subscription_frames().map(|frame| frame.with_extra_body_byte().build());

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(DecodeError::InvalidLength)))
    );
}
