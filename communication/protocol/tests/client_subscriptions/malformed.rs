use crate::fixtures::*;
use protocol::{DecodeError, FrameCodec};

#[test]
fn client_subscription_rejections_reject_unknown_reason_codes() {
    for bytes in client_subscription_frames_with_unknown_rejections() {
        let decoded = FrameCodec::default().decode(&bytes);

        assert_eq!(
            decoded,
            Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
        );
    }
}

#[test]
fn client_subscriptions_require_both_identifiers() {
    for bytes in client_subscription_frames_with_missing_identifiers() {
        let decoded = FrameCodec::default().decode(&bytes);

        assert_eq!(
            decoded,
            Err(DecodeError::InvalidMessage(
                postcard::Error::DeserializeUnexpectedEnd
            ))
        );
    }
}

#[test]
fn client_subscription_identifiers_cannot_overflow_their_representation() {
    for bytes in client_subscription_frames_with_overflowing_identifiers() {
        let decoded = FrameCodec::default().decode(&bytes);

        assert_eq!(
            decoded,
            Err(DecodeError::InvalidMessage(
                postcard::Error::DeserializeBadVarint
            ))
        );
    }
}

#[test]
fn client_subscription_identifiers_require_complete_varints() {
    for bytes in client_subscription_frames_with_truncated_varints() {
        let decoded = FrameCodec::default().decode(&bytes);

        assert_eq!(
            decoded,
            Err(DecodeError::InvalidMessage(
                postcard::Error::DeserializeUnexpectedEnd
            ))
        );
    }
}

#[test]
fn client_subscriptions_reject_trailing_body_bytes() {
    for bytes in client_subscription_frames_with_trailing_bytes() {
        let decoded = FrameCodec::default().decode(&bytes);

        assert_eq!(decoded, Err(DecodeError::InvalidLength));
    }
}

#[test]
fn partial_client_subscription_frames_wait_for_the_remaining_bytes() {
    for bytes in incomplete_client_subscription_frames() {
        let decoded = FrameCodec::default().decode(&bytes);

        assert_eq!(decoded, Ok(None));
    }
}
