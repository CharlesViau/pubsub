use crate::fixtures::server_protocol::*;
use crate::fixtures::*;
use protocol::{EncodeError, Packet, Reliability, ServerProtocol};

#[test]
fn a_response_appends_its_supplied_identifier_and_packet() {
    let protocol = a_server_protocol().build();
    let frame = a_frame().with_packet(Packet::PublishAccepted).build();
    let mut output = reliable_publish_bytes();
    let mut expected = reliable_publish_bytes();
    expected.extend_from_slice(&publish_accepted_bytes());

    protocol.encode_response(frame, &mut output).unwrap();

    assert_eq!(output, expected);
}

#[test]
fn oversized_responses_and_deliveries_preserve_existing_output() {
    let response_length = publish_accepted_bytes().len();
    let delivery_length = reliable_delivery_bytes().len();
    let maximum = response_length - 1;
    let protocol = a_server_protocol()
        .with_maximum_frame_bytes(maximum)
        .build();
    let mut response_output = reliable_publish_bytes();
    let mut delivery_output = reliable_publish_bytes();

    let response = protocol.encode_response(
        a_frame().with_packet(Packet::PublishAccepted).build(),
        &mut response_output,
    );
    let delivery = protocol.encode_delivery(a_delivery().build(), &mut delivery_output);

    assert_eq!(
        (response, delivery, response_output, delivery_output),
        (
            Err(EncodeError::FrameTooLarge {
                length: response_length,
                maximum
            }),
            Err(EncodeError::FrameTooLarge {
                length: delivery_length,
                maximum
            }),
            reliable_publish_bytes(),
            reliable_publish_bytes()
        )
    );
}

#[test]
fn a_delivery_takes_the_form_of_the_channel_it_travels_on() {
    let protocol = a_server_protocol().build();

    for (reliability, expected) in [
        (Reliability::Reliable, reliable_delivery_bytes()),
        (
            Reliability::Unreliable,
            unreliable_delivery_datagram_bytes(),
        ),
    ] {
        let mut encoded = Vec::new();

        protocol
            .encode_delivery(
                a_delivery().with_reliability(reliability).build(),
                &mut encoded,
            )
            .unwrap();

        assert_eq!(encoded, expected, "{reliability:?}");
    }
}
