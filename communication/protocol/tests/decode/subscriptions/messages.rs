use crate::fixtures::*;
use protocol::{DecodedFrame, FrameCodec, Packet, SubscriptionRejection};

#[test]
fn subscription_permission_rejections_decode_from_independent_wire_bytes() {
    let cases = subscription_permission_rejections();

    let decoded = cases
        .each_ref()
        .map(|(_, bytes)| FrameCodec::default().decode(bytes).unwrap());
    let expected = cases.each_ref().map(|(packet, bytes)| {
        Some(DecodedFrame {
            frame: a_frame().with_packet(*packet).build(),
            consumed: bytes.len(),
        })
    });

    assert_eq!(decoded, expected);
}

#[test]
fn subscription_request_decodes_from_independent_wire_bytes() {
    let bytes = subscribe_bytes();
    let expected = a_frame()
        .with_packet(Packet::Subscribe(a_topic_id()))
        .build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: expected,
            consumed: bytes.len()
        })
    );
}

#[test]
fn subscription_acceptance_decodes_from_independent_wire_bytes() {
    let bytes = subscribe_accepted_bytes();
    let expected = a_frame().with_packet(Packet::SubscribeAccepted).build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: expected,
            consumed: bytes.len()
        })
    );
}

#[test]
fn subscription_rejection_decodes_from_independent_wire_bytes() {
    let bytes = subscribe_rejected_bytes();
    let expected = a_frame()
        .with_packet(Packet::SubscribeRejected(
            SubscriptionRejection::TopicNotRegistered,
        ))
        .build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: expected,
            consumed: bytes.len()
        })
    );
}

#[test]
fn unsubscription_request_decodes_from_independent_wire_bytes() {
    let bytes = unsubscribe_bytes();
    let expected = a_frame()
        .with_packet(Packet::Unsubscribe(a_topic_id()))
        .build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: expected,
            consumed: bytes.len()
        })
    );
}

#[test]
fn unsubscription_acceptance_decodes_from_independent_wire_bytes() {
    let bytes = unsubscribe_accepted_bytes();
    let expected = a_frame().with_packet(Packet::UnsubscribeAccepted).build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: expected,
            consumed: bytes.len()
        })
    );
}

#[test]
fn unsubscription_rejection_decodes_from_independent_wire_bytes() {
    let bytes = unsubscribe_rejected_bytes();
    let expected = a_frame()
        .with_packet(Packet::UnsubscribeRejected(
            SubscriptionRejection::TopicNotRegistered,
        ))
        .build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: expected,
            consumed: bytes.len()
        })
    );
}
