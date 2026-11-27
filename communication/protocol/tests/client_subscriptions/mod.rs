mod malformed;

use crate::fixtures::*;
use protocol::{APPLICATION_PROTOCOL, FrameCodec, PROTOCOL_VERSION};

#[test]
fn targeted_subscriptions_use_protocol_version_nine() {
    assert_eq!(
        (PROTOCOL_VERSION, APPLICATION_PROTOCOL),
        (12, b"pubsub/12".as_slice())
    );
}

#[test]
fn client_subscription_packets_match_independent_wire_bytes() {
    for (frame, expected) in client_subscription_wire_cases() {
        let mut encoded = Vec::new();

        FrameCodec::default()
            .encode_into(frame, &mut encoded)
            .unwrap();

        assert_eq!(encoded, expected);
    }
}

#[test]
fn client_subscription_packets_decode_from_independent_wire_bytes() {
    for (expected, bytes) in client_subscription_wire_cases() {
        let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

        assert_eq!(decoded.frame, expected);
    }
}

#[test]
fn maximum_subscription_identifiers_match_independent_wire_bytes() {
    for (frame, expected) in maximum_client_subscription_wire_cases() {
        let mut encoded = Vec::new();

        FrameCodec::default()
            .encode_into(frame, &mut encoded)
            .unwrap();

        assert_eq!(encoded, expected);
    }
}

#[test]
fn maximum_subscription_identifiers_decode_from_independent_wire_bytes() {
    for (expected, bytes) in maximum_client_subscription_wire_cases() {
        let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

        assert_eq!(decoded.frame, expected);
    }
}
