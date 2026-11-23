use crate::fixtures::client_protocol::a_client_protocol;
use crate::fixtures::*;
use protocol::{ClientProtocol, EncodeError, FrameCodec};
use std::num::NonZeroUsize;

#[test]
fn an_unreliable_publication_appends_an_unsolicited_datagram_frame() {
    let publication = a_publish().build();
    let mut output = publish_accepted_bytes();
    let mut expected = output.clone();
    expected.extend_from_slice(&unreliable_publication_datagram_bytes());

    a_client_protocol()
        .encode_unreliable_publication(publication.topic_id, publication.payload, &mut output)
        .unwrap();

    assert_eq!(output, expected);
}

#[test]
fn an_oversized_unreliable_publication_preserves_existing_output() {
    let publication = a_publish().build();
    let length = unreliable_publication_datagram_bytes().len();
    let maximum = length - 1;
    let protocol = ClientProtocol::new(FrameCodec::new(NonZeroUsize::new(maximum).unwrap()));
    let mut output = publish_accepted_bytes();

    let result = protocol.encode_unreliable_publication(
        publication.topic_id,
        publication.payload,
        &mut output,
    );

    assert_eq!(
        (result, output),
        (
            Err(EncodeError::FrameTooLarge { length, maximum }),
            publish_accepted_bytes()
        )
    );
}
