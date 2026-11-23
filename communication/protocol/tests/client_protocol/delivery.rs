use crate::fixtures::client_protocol::*;
use crate::fixtures::*;
use protocol::{Frame, Packet, ProtocolError, Reliability, RequestId};

#[test]
fn a_reliable_delivery_borrows_the_payload_from_its_input_frame() {
    let bytes = reliable_delivery_bytes();
    let expected_payload = reference_delivery_payload(&bytes);

    let delivery = a_client_protocol()
        .decode_reliable_delivery(&bytes)
        .unwrap();

    assert_eq!(
        (delivery, delivery.payload.as_ptr_range()),
        (a_delivery().build(), expected_payload.as_ptr_range())
    );
}

#[test]
fn a_delivery_stream_rejects_a_reply_packet() {
    let bytes = encoded_frame(
        a_frame()
            .with_request_id(RequestId::UNSOLICITED)
            .with_packet(Packet::PublishAccepted)
            .build(),
    );

    let outcome = a_client_protocol().decode_reliable_delivery(&bytes);

    assert_eq!(outcome, Err(ProtocolError::UnexpectedPacket));
}

#[test]
fn a_reliable_stream_rejects_an_unreliable_delivery() {
    let bytes = encoded_frame(Frame::delivery(
        a_delivery()
            .with_reliability(Reliability::Unreliable)
            .build(),
    ));

    let outcome = a_client_protocol().decode_reliable_delivery(&bytes);

    assert_eq!(outcome, Err(ProtocolError::UnexpectedReliability));
}

#[test]
fn a_nonzero_delivery_identifier_takes_precedence_over_packet_and_reliability_checks() {
    let packets = [
        Packet::PublishAccepted,
        Packet::Delivery(
            a_delivery()
                .with_reliability(Reliability::Unreliable)
                .build(),
        ),
    ];

    for packet in packets {
        let bytes = encoded_frame(a_frame().with_packet(packet).build());

        let outcome = a_client_protocol().decode_reliable_delivery(&bytes);

        assert_eq!(
            outcome,
            Err(ProtocolError::UnexpectedRequestId {
                expected: RequestId::UNSOLICITED,
                received: a_request_id(),
            })
        );
    }
}
