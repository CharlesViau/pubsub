use crate::fixtures::*;
use protocol::{DecodedFrame, Frame, FrameCodec, Packet, Reliability};

#[test]
fn a_reliable_delivery_decodes_from_the_wire_format() {
    let bytes = reliable_delivery_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap();

    assert_eq!(
        decoded,
        Some(DecodedFrame {
            frame: Frame::delivery(a_delivery().build()),
            consumed: bytes.len(),
        })
    );
}

#[test]
fn an_unreliable_delivery_decodes_from_its_wire_tag() {
    let bytes = unreliable_delivery_bytes();
    let expected = Frame::delivery(
        a_delivery()
            .with_reliability(Reliability::Unreliable)
            .build(),
    );

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(decoded.frame, expected);
}

#[test]
fn a_delivery_can_have_an_empty_payload() {
    let bytes = empty_delivery_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(
        decoded.frame,
        Frame::delivery(a_delivery().with_payload(&[]).build())
    );
}

#[test]
fn a_delivery_preserves_opaque_binary_payload_bytes() {
    let codec = FrameCodec::default();
    let frame = Frame::delivery(a_delivery().with_payload(a_binary_payload()).build());
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();

    assert_eq!(decoded.frame, frame);
}

#[test]
fn a_delivery_payload_borrows_its_exact_range_in_the_input() {
    let bytes = reliable_delivery_bytes();
    let expected_payload = reference_delivery_payload(&bytes);

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();
    let Packet::Delivery(delivery) = decoded.frame.packet else {
        panic!("the fixture encodes a delivery");
    };

    assert_eq!(
        delivery.payload.as_ptr_range(),
        expected_payload.as_ptr_range()
    );
}
