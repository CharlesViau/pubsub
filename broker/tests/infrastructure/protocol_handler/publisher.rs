use crate::fixtures::client::a_client_id;
use crate::fixtures::protocol_handler::*;
use crate::fixtures::topic::a_topic_id;
use broker::domain::message::Reliability;
use broker::infrastructure::protocol_handler::PublishHandler;
use protocol::{DecodedFrame, Frame, FrameCodec, Packet};

#[test]
fn an_in_memory_publisher_handles_a_publication_without_a_tokio_runtime() {
    let publisher = an_in_memory_publisher();
    let handler = PublishHandler::new(publisher.clone(), FrameCodec::default());
    let input = a_publish_request()
        .with_request_id(another_request_id())
        .with_reliability(protocol::Reliability::Unreliable)
        .with_payload(an_opaque_payload())
        .build();
    let mut output = Vec::new();

    complete_immediately(handler.handle_next(&input, &mut output))
        .unwrap()
        .unwrap();
    let response = decode_response(&output);
    let received = publisher
        .take_next_message_for_client(a_client_id())
        .unwrap();

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: another_request_id(),
                packet: Packet::PublishAccepted,
            },
            consumed: output.len(),
        }
    );
    assert_eq!(
        (
            received.topic_id,
            received.reliability,
            received.payload.as_slice()
        ),
        (a_topic_id(), Reliability::Unreliable, an_opaque_payload())
    );
}
