use crate::fixtures::*;
use protocol::{
    DecodedFrame, FrameCodec, Packet, PublishRejection, Reliability, RequestId, TopicId,
};

#[test]
fn reliable_publication_decodes_from_independent_wire_bytes() {
    let bytes = reliable_publish_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: a_frame().build(),
            consumed: bytes.len()
        })
    );
}

#[test]
fn unreliable_publication_decodes_from_its_wire_tag() {
    let bytes = unreliable_publish_bytes();
    let expected = a_frame()
        .with_packet(Packet::Publish(
            a_publish()
                .with_reliability(Reliability::Unreliable)
                .build(),
        ))
        .build();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(decoded.frame, expected);
}

#[test]
fn accepted_response_decodes_its_request_id() {
    let bytes = accepted_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(
        decoded.frame,
        a_frame().with_packet(Packet::PublishAccepted).build()
    );
}

#[test]
fn unknown_topic_rejection_decodes_from_its_reason_code() {
    let bytes = unregistered_topic_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(
        decoded.frame,
        a_frame()
            .with_packet(Packet::PublishRejected(
                PublishRejection::TopicNotRegistered
            ))
            .build()
    );
}

#[test]
fn full_topic_rejection_decodes_from_its_reason_code() {
    let bytes = full_topic_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(
        decoded.frame,
        a_frame()
            .with_packet(Packet::PublishRejected(PublishRejection::TopicQueueFull))
            .build()
    );
}

#[test]
fn an_empty_publication_payload_round_trips() {
    let codec = FrameCodec::default();
    let frame = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&[]).build()))
        .build();
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();

    assert_eq!(decoded.frame, frame);
}

#[test]
fn binary_payload_bytes_round_trip_without_text_conversion() {
    let codec = FrameCodec::default();
    let frame = a_frame()
        .with_packet(Packet::Publish(
            a_publish().with_payload(a_binary_payload()).build(),
        ))
        .build();
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();

    assert_eq!(decoded.frame, frame);
}

#[test]
fn maximum_identifier_values_round_trip_without_truncation() {
    let codec = FrameCodec::default();
    let frame = a_frame()
        .with_request_id(RequestId(u64::MAX))
        .with_packet(Packet::Publish(
            a_publish().with_topic_id(TopicId(u32::MAX)).build(),
        ))
        .build();
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();

    assert_eq!(decoded.frame, frame);
}

#[test]
fn a_frame_at_the_default_maximum_round_trips_with_the_full_length_prefix() {
    let codec = FrameCodec::default();
    let payload = a_maximum_payload();
    let frame = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&payload).build()))
        .build();
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();

    assert_eq!(
        &encoded[..LENGTH_PREFIX_BYTES],
        &maximum_frame_length_prefix()
    );
    assert_eq!(encoded.len(), EXPECTED_DEFAULT_MAX_FRAME_LENGTH);
    assert_eq!(decoded.frame, frame);
}

#[test]
fn decoded_payload_borrows_the_input_buffer() {
    let bytes = reliable_publish_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();
    let Packet::Publish(publication) = decoded.frame.packet else {
        panic!("the fixture encodes a publication");
    };

    assert_eq!(
        publication.payload.as_ptr(),
        reference_publication_payload(&bytes).as_ptr()
    );
}
