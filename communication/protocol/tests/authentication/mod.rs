use crate::fixtures::*;
use protocol::{FrameCodec, Packet};

#[test]
fn authentication_packets_match_the_wire_format() {
    for (frame, expected) in authentication_wire_cases() {
        let mut encoded = Vec::new();

        FrameCodec::default()
            .encode_into(frame, &mut encoded)
            .unwrap();

        assert_eq!(encoded, expected);
    }
}

#[test]
fn authentication_packets_decode_from_the_wire_format() {
    for (expected, bytes) in authentication_wire_cases() {
        let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

        assert_eq!(decoded.frame, expected);
    }
}

#[test]
fn decoded_authentication_borrows_the_access_token() {
    let bytes = authentication_bytes();

    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();
    let Packet::Authenticate(request) = decoded.frame.packet else {
        panic!("authentication request expected")
    };
    let token_offset = bytes.len() - an_access_token().len();

    assert_eq!(
        request.access_token().as_ptr(),
        bytes[token_offset..].as_ptr()
    );
}

#[test]
fn authentication_debug_output_does_not_disclose_the_access_token() {
    let frame = an_authentication_frame();

    let rendered = format!("{frame:?}");

    assert!(!rendered.contains(an_access_token()));
}
