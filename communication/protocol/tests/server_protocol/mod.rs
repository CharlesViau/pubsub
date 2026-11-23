mod authentication;
mod encoding;
mod requests;
mod unreliable_publication;

use crate::fixtures::server_protocol::*;
use crate::fixtures::*;
use protocol::{ServerProtocol, minimum_server_frame_length};

#[test]
fn the_minimum_server_frame_limit_accommodates_maximum_control_identifiers() {
    let maximum = minimum_server_frame_length();
    let protocol = a_server_protocol()
        .with_maximum_frame_bytes(maximum)
        .build();

    for (frame, expected) in maximum_client_subscription_wire_cases() {
        let mut encoded = Vec::new();
        protocol.encode_response(frame, &mut encoded).unwrap();

        assert_eq!((maximum, encoded), (REQUIRED_CONTROL_FRAME_BYTES, expected));
    }
}
