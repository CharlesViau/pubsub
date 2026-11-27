use crate::fixtures::client::a_client_id;
use crate::fixtures::request_handler::*;
use crate::fixtures::topic::a_topic_id;
use broker::Reliability;
use protocol::{DecodedFrame, Delivery, Frame, Packet, PublishRejection, TopicId};

#[test]
fn an_in_memory_publisher_handles_a_publication_without_a_tokio_runtime() {
    let publisher = an_in_memory_publisher();
    let handler = an_in_memory_request_processor(publisher.clone());
    let input = a_publish_request()
        .with_request_id(another_request_id())
        .with_reliability(protocol::Reliability::Unreliable)
        .with_payload(an_opaque_payload())
        .build();
    let mut output = Vec::new();

    complete_immediately(handler.handle_next(&input, &mut output))
        .unwrap()
        .unwrap();
    let response = decode_frame(&output);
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

#[test]
fn a_valid_publication_whose_delivery_would_not_fit_is_refused_and_reaches_nobody() {
    let publisher = an_in_memory_publisher();
    let handler = an_in_memory_request_processor(publisher.clone());
    let input = a_publish_request()
        .with_payload(&a_payload_one_byte_too_large_to_deliver(a_client_id()))
        .build();
    let mut output = Vec::new();

    complete_immediately(handler.handle_next(&input, &mut output))
        .unwrap()
        .unwrap();
    let reply = decode_frame(&output).frame.packet;
    let received = publisher.take_next_message_for_client(a_client_id());

    assert_eq!(
        (reply, received.is_none()),
        (Packet::PublishRejected(PublishRejection::TooLarge), true)
    );
}

#[test]
fn the_largest_publication_that_can_be_delivered_is_accepted() {
    let publisher = an_in_memory_publisher();
    let handler = an_in_memory_request_processor(publisher.clone());
    let payload = the_largest_deliverable_payload(a_client_id());
    let input = a_publish_request().with_payload(&payload).build();
    let mut output = Vec::new();

    complete_immediately(handler.handle_next(&input, &mut output))
        .unwrap()
        .unwrap();
    let reply = decode_frame(&output).frame.packet;
    let received = publisher
        .take_next_message_for_client(a_client_id())
        .unwrap();

    assert_eq!(
        (reply, received.payload.len()),
        (Packet::PublishAccepted, payload.len())
    );
}

#[test]
fn an_accepted_publication_reaches_the_broker_already_encoded_for_its_recipients() {
    let publisher = an_in_memory_publisher();
    let handler = an_in_memory_request_processor(publisher.clone());
    let input = a_publish_request()
        .with_payload(an_opaque_payload())
        .build();

    complete_immediately(handler.handle_next(&input, &mut Vec::new()))
        .unwrap()
        .unwrap();
    let received = publisher
        .take_next_message_for_client(a_client_id())
        .unwrap();
    let encoded = received
        .wire_frame
        .get()
        .expect("the delivery was encoded when the publication was admitted");

    assert_eq!(
        decode_frame(encoded).frame,
        Frame::delivery(
            Delivery::new(TopicId(a_topic_id().0), an_opaque_payload())
                .sent_by(protocol::ClientId(a_client_id().0))
        )
    );
}
