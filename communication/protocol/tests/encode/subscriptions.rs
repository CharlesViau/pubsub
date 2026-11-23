use crate::fixtures::*;
use protocol::{FrameCodec, Packet, SubscriptionRejection};

#[test]
fn subscription_permission_rejections_match_the_wire_format() {
    let cases = subscription_permission_rejections();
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
fn subscription_request_matches_the_wire_format() {
    let frame = a_frame()
        .with_packet(Packet::Subscribe(a_topic_id()))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, subscribe_bytes());
}

#[test]
fn subscription_acceptance_matches_the_wire_format() {
    let frame = a_frame().with_packet(Packet::SubscribeAccepted).build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, subscribe_accepted_bytes());
}

#[test]
fn subscription_rejection_matches_the_wire_format() {
    let frame = a_frame()
        .with_packet(Packet::SubscribeRejected(
            SubscriptionRejection::TopicNotRegistered,
        ))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, subscribe_rejected_bytes());
}

#[test]
fn unsubscription_request_matches_the_wire_format() {
    let frame = a_frame()
        .with_packet(Packet::Unsubscribe(a_topic_id()))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, unsubscribe_bytes());
}

#[test]
fn unsubscription_acceptance_matches_the_wire_format() {
    let frame = a_frame().with_packet(Packet::UnsubscribeAccepted).build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, unsubscribe_accepted_bytes());
}

#[test]
fn unsubscription_rejection_matches_the_wire_format() {
    let frame = a_frame()
        .with_packet(Packet::UnsubscribeRejected(
            SubscriptionRejection::TopicNotRegistered,
        ))
        .build();
    let mut encoded = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .unwrap();

    assert_eq!(encoded, unsubscribe_rejected_bytes());
}
