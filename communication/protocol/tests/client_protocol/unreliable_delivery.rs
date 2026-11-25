use crate::fixtures::client_protocol::*;
use crate::fixtures::*;
use protocol::{ClientProtocol, DecodeError, FrameCodec, ProtocolError, Reliability};
use std::num::NonZeroUsize;

#[test]
fn an_unreliable_delivery_borrows_the_datagram_payload() {
    let bytes = unreliable_delivery_datagram_bytes();

    let delivery = a_client_protocol()
        .decode_unreliable_delivery(&bytes)
        .unwrap();

    assert_eq!(
        (delivery, delivery.payload.as_ptr_range()),
        (
            a_delivery()
                .with_reliability(Reliability::Unreliable)
                .build(),
            bytes[DELIVERY_DATAGRAM_FIELD_BYTES..].as_ptr_range()
        )
    );
}

#[test]
fn a_delivery_datagram_names_the_client_that_published_it() {
    let (expected, bytes) = a_sender_stamped_delivery_datagram();

    let delivery = a_client_protocol().decode_unreliable_delivery(&bytes);

    assert_eq!(delivery, Ok(expected));
}

#[test]
fn a_delivery_datagram_with_an_identifier_that_does_not_fit_is_rejected() {
    let bytes = a_delivery_datagram_with_an_oversized_topic();

    let result = a_client_protocol().decode_unreliable_delivery(&bytes);

    assert!(matches!(
        result,
        Err(ProtocolError::Decode(DecodeError::InvalidMessage(_)))
    ));
}

#[test]
fn a_delivery_datagram_cut_inside_its_fields_is_rejected() {
    let protocol = a_client_protocol();
    let bytes = unreliable_delivery_datagram_bytes();

    for length in 0..DELIVERY_DATAGRAM_FIELD_BYTES {
        let result = protocol.decode_unreliable_delivery(&bytes[..length]);

        assert!(
            matches!(
                result,
                Err(ProtocolError::Decode(DecodeError::InvalidMessage(_)))
            ),
            "{length} bytes"
        );
    }
}

#[test]
fn an_unreliable_delivery_respects_the_configured_frame_limit() {
    let bytes = unreliable_delivery_datagram_bytes();
    let length = bytes.len();
    let maximum = length - 1;
    let protocol = ClientProtocol::new(FrameCodec::new(NonZeroUsize::new(maximum).unwrap()));

    let result = protocol.decode_unreliable_delivery(&bytes);

    assert_eq!(
        result,
        Err(ProtocolError::Decode(DecodeError::FrameTooLarge {
            length,
            maximum
        }))
    );
}
