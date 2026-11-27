//! A message is encoded once, wherever it is first needed, and every
//! recipient is sent those same bytes.

use crate::fixtures::message_builder::a_message;
use crate::fixtures::request_handler::outbound::*;
use crate::fixtures::request_handler::{an_opaque_payload, decode_frame};
use protocol::Packet;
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
fn a_message_too_large_to_deliver_keeps_no_bytes() {
    let message = a_message().with_payload(an_opaque_payload()).build();

    let refused = an_encoder_without_body_capacity().frame_of(&message);

    assert!(refused.is_err());
    assert!(message.wire_frame.get().is_none());
}
