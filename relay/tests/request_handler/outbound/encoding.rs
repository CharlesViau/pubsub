use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::request_handler::outbound::*;
use crate::fixtures::request_handler::{a_response_buffer, an_opaque_payload, decode_frame};
use crate::fixtures::topic::{a_topic_id, another_topic_id};
use broker::Reliability as MessageReliability;
use protocol::{
    DecodedFrame, Delivery, EncodeError, Frame, Packet, Reliability, RequestId, TopicId,
};
use std::sync::Arc;

#[test]
fn a_reliable_message_encodes_as_an_unsolicited_delivery() {
    let message = a_message()
        .with_topic_id(another_topic_id())
        .with_payload(an_opaque_payload())
        .build();
    let encoder = a_delivery_encoder();
    let mut output = Vec::new();

    encoder.encode_into(&message, &mut output).unwrap();
    let decoded = decode_frame(&output);

    assert_eq!(
        decoded,
        DecodedFrame {
            frame: Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::Delivery(Delivery {
                    topic_id: TopicId(another_topic_id().0),
                    sender: protocol::ClientId::RELAY,
                    reliability: Reliability::Reliable,
                    payload: an_opaque_payload(),
                }),
            },
            consumed: output.len(),
        }
    );
}

#[test]
fn an_unreliable_message_keeps_its_reliability_on_the_wire() {
    let message = a_message()
        .with_reliability(MessageReliability::Unreliable)
        .build();
    let encoder = a_delivery_encoder();
    let mut output = Vec::new();

    encoder.encode_into(&message, &mut output).unwrap();
    let decoded = decode_frame(&output);

    assert_eq!(
        decoded,
        DecodedFrame {
            frame: Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::Delivery(Delivery {
                    topic_id: TopicId(a_topic_id().0),
                    sender: protocol::ClientId::RELAY,
                    reliability: Reliability::Unreliable,
                    payload: a_payload(),
                }),
            },
            consumed: output.len(),
        }
    );
}

#[test]
fn a_delivery_is_appended_without_replacing_existing_output() {
    let message = a_message().build();
    let encoder = a_delivery_encoder();
    let mut output = a_response_buffer();
    let original_length = output.len();

    encoder.encode_into(&message, &mut output).unwrap();
    let decoded = decode_frame(&output[original_length..]);

    assert_eq!(&output[..original_length], a_response_buffer());
    assert_eq!(
        decoded,
        DecodedFrame {
            frame: Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::Delivery(Delivery {
                    topic_id: TopicId(a_topic_id().0),
                    sender: protocol::ClientId::RELAY,
                    reliability: Reliability::Reliable,
                    payload: a_payload(),
                }),
            },
            consumed: output.len() - original_length,
        }
    );
}

#[test]
fn an_oversized_delivery_preserves_output_and_can_retry_the_same_shared_message() {
    let message = Arc::new(a_message().with_payload(an_opaque_payload()).build());
    let limited = an_encoder_without_body_capacity();
    let mut output = a_response_buffer();
    let original_length = output.len();

    let rejected = limited.encode_into(&message, &mut output);
    let output_after_rejection = output.clone();
    a_delivery_encoder()
        .encode_into(&message, &mut output)
        .unwrap();
    let decoded = decode_frame(&output[original_length..]);

    assert_eq!(
        rejected,
        Err(EncodeError::FrameTooLarge {
            length: output.len() - original_length,
            maximum: FRAME_PREFIX_BYTES,
        }
        .into())
    );
    assert_eq!(output_after_rejection, a_response_buffer());
    assert_eq!(
        decoded,
        DecodedFrame {
            frame: Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::Delivery(Delivery {
                    topic_id: TopicId(a_topic_id().0),
                    sender: protocol::ClientId::RELAY,
                    reliability: Reliability::Reliable,
                    payload: an_opaque_payload(),
                }),
            },
            consumed: output.len() - original_length,
        }
    );
}
