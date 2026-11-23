use crate::fixtures::*;
use protocol::{DecodeError, FrameCodec};

#[test]
fn complete_frames_with_truncated_deliveries_are_rejected() {
    let codec = FrameCodec::default();
    let frames = frames_with_truncated_deliveries();

    let results: Vec<_> = frames.iter().map(|bytes| codec.decode(bytes)).collect();

    assert!(results.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    )));
}

#[test]
fn a_delivery_with_unknown_reliability_is_rejected() {
    let bytes = delivery_bytes_with_unknown_reliability();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
    );
}

#[test]
fn bytes_after_a_delivery_payload_have_an_invalid_length() {
    let bytes = an_encoded_delivery().with_extra_body_byte().build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(result, Err(DecodeError::InvalidLength));
}

#[test]
fn a_delivery_payload_cannot_borrow_from_the_following_frame() {
    let bytes = an_encoded_delivery_with_payload_length_beyond_frame()
        .with_suffix(&subscribe_accepted_bytes())
        .build();

    let result = FrameCodec::default().decode(&bytes);

    assert_eq!(
        result,
        Err(DecodeError::InvalidMessage(
            postcard::Error::DeserializeUnexpectedEnd
        ))
    );
}
