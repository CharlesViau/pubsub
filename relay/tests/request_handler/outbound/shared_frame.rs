//! A message is encoded once, wherever it is first needed, and every
//! recipient is sent those same bytes.

use crate::fixtures::message_builder::a_message;
use crate::fixtures::request_handler::outbound::*;
use crate::fixtures::request_handler::{an_opaque_payload, decode_delivery_datagram, decode_frame};
use broker::Reliability;
use protocol::{EncodeError, Packet};
use std::sync::Barrier;

#[test]
fn recipients_of_the_same_message_share_its_encoded_bytes() {
    let encoder = a_delivery_encoder();
    let message = a_message().build();

    let first = encoder.frame_of(&message).unwrap();
    let second = encoder.frame_of(&message).unwrap();

    assert_eq!(first.as_ptr(), second.as_ptr());
}

#[test]
fn each_message_has_its_own_encoded_bytes() {
    let encoder = a_delivery_encoder();
    let message = a_message().build();
    let another_message = a_message().build();

    let first = encoder.frame_of(&message).unwrap();
    let second = encoder.frame_of(&another_message).unwrap();

    assert_ne!(first.as_ptr(), second.as_ptr());
}

#[test]
fn the_shared_bytes_are_the_delivery_of_that_message() {
    let encoder = a_delivery_encoder();
    let message = a_message().with_payload(an_opaque_payload()).build();

    let frame = encoder.frame_of(&message).unwrap();
    let Packet::Delivery(delivery) = decode_frame(&frame).frame.packet else {
        panic!("the shared bytes are a delivery");
    };

    assert_eq!(delivery.payload, an_opaque_payload());
}

#[test]
fn recipients_encoding_at_the_same_moment_send_the_same_bytes() {
    let encoder = a_delivery_encoder();
    let message = a_message().build();
    let together = Barrier::new(2);
    let encode = || {
        together.wait();
        encoder.frame_of(&message).unwrap()
    };

    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(encode);
        let second = scope.spawn(encode);
        (first.join().unwrap(), second.join().unwrap())
    });

    assert_eq!(first.as_ptr(), second.as_ptr());
}

#[test]
fn a_rejected_encoding_can_retry_with_sufficient_capacity() {
    let message = a_message().with_payload(an_opaque_payload()).build();

    let refused = an_encoder_without_body_capacity().frame_of(&message);
    let frame = a_delivery_encoder().frame_of(&message).unwrap();
    let Packet::Delivery(delivery) = decode_frame(&frame).frame.packet else {
        panic!("the encoded message is a delivery");
    };

    assert_eq!(
        (refused.is_err(), delivery.payload),
        (true, an_opaque_payload())
    );
}

#[test]
fn replacing_a_payload_discards_its_previous_encoding() {
    let encoder = a_delivery_encoder();
    let mut message = a_message().build();
    let original = encoder.frame_of(&message).unwrap();

    message.set_payload(an_opaque_payload().to_vec());
    let updated = encoder.frame_of(&message).unwrap();
    let Packet::Delivery(delivery) = decode_frame(&updated).frame.packet else {
        panic!("the encoded message is a delivery");
    };

    assert_eq!(
        (delivery.payload, updated != original),
        (an_opaque_payload(), true)
    );
}

#[test]
fn changing_reliability_replaces_the_frame_with_a_datagram() {
    let encoder = a_delivery_encoder();
    let mut message = a_message().with_payload(an_opaque_payload()).build();
    let original = encoder.frame_of(&message).unwrap();

    message.set_reliability(Reliability::Unreliable);
    let updated = encoder.frame_of(&message).unwrap();
    let Packet::Delivery(delivery) = decode_delivery_datagram(&updated).frame.packet else {
        panic!("the encoded message is a delivery");
    };

    assert_eq!(
        (delivery.reliability, delivery.payload, updated != original),
        (protocol::Reliability::Unreliable, an_opaque_payload(), true)
    );
}

#[test]
fn a_cached_frame_still_has_to_fit_the_receiving_encoders_limit() {
    let message = a_message().build();
    let frame = a_delivery_encoder().frame_of(&message).unwrap();

    let rejected = an_encoder_without_body_capacity().frame_of(&message);

    assert_eq!(
        rejected,
        Err(EncodeError::FrameTooLarge {
            length: frame.len(),
            maximum: FRAME_PREFIX_BYTES,
        }
        .into())
    );
}

#[test]
fn bytes_from_another_encoder_are_not_sent_as_a_delivery() {
    let encoder = a_delivery_encoder();
    let message = a_message().with_payload(an_opaque_payload()).build();
    message.encoded_with(&AnotherMessageEncoder).unwrap();

    let frame = encoder.frame_of(&message).unwrap();
    let Packet::Delivery(delivery) = decode_frame(&frame).frame.packet else {
        panic!("the encoded message is a delivery");
    };

    assert_eq!(delivery.payload, an_opaque_payload());
}
