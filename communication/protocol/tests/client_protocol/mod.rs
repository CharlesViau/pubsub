mod delivery;
mod framing;
mod reply;
mod unreliable_delivery;
mod unreliable_publication;

use crate::fixtures::*;
use protocol::{ClientProtocol, EncodeError, FrameCodec};
use std::num::NonZeroUsize;

#[test]
fn encoding_a_request_appends_its_supplied_identifier_and_packet() {
    let protocol = ClientProtocol::new(FrameCodec::default());
    let frame = a_frame().build();
    let mut output = publish_accepted_bytes();
    let mut expected = publish_accepted_bytes();
    expected.extend_from_slice(&reliable_publish_bytes());

    protocol
        .encode_request(frame.request_id, frame.packet, &mut output)
        .unwrap();

    assert_eq!(output, expected);
}

#[test]
fn an_encoding_failure_preserves_existing_output_and_the_configured_limit() {
    let frame = a_frame().build();
    let length = reliable_publish_bytes().len();
    let maximum = length - 1;
    let protocol = ClientProtocol::new(FrameCodec::new(NonZeroUsize::new(maximum).unwrap()));
    let mut output = publish_accepted_bytes();

    let result = protocol.encode_request(frame.request_id, frame.packet, &mut output);

    assert_eq!(
        (result, output),
        (
            Err(EncodeError::FrameTooLarge { length, maximum }),
            publish_accepted_bytes()
        )
    );
}
