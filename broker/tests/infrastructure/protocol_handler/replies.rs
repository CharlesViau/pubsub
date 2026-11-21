use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::another_payload;
use crate::fixtures::protocol_handler::*;
use crate::fixtures::topic::another_topic_id;
use protocol::{DecodedFrame, Frame, Packet, PublishRejection};

#[tokio::test]
async fn a_publication_returns_an_encoded_acceptance_with_its_request_id() {
    let exchange = a_protocol_exchange().build();
    let input = a_publish_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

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
}

#[tokio::test]
async fn an_unknown_topic_returns_a_rejection_without_publishing() {
    let exchange = a_protocol_exchange().build();
    let input = a_publish_request()
        .with_topic_id(another_topic_id())
        .build();
    let mut output = Vec::new();

    let handled = exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    let mut stopped = exchange.stop().await;
    let received = stopped.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::PublishRejected(PublishRejection::TopicNotRegistered),
            },
            consumed: output.len(),
        }
    );
    assert!(handled.dispatch_reports.is_empty());
    assert!(received.is_none());
}

#[tokio::test]
async fn a_full_topic_returns_an_encoded_queue_full_rejection() {
    let exchange = a_protocol_exchange().with_full_topic().build();
    let input = a_publish_request().build();
    let mut output = Vec::new();

    let handled = exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::PublishRejected(PublishRejection::TopicQueueFull),
            },
            consumed: output.len(),
        }
    );
    assert!(handled.dispatch_reports.is_empty());
}

#[tokio::test]
async fn a_full_mailbox_still_returns_acceptance_and_the_dispatch_report() {
    let exchange = a_protocol_exchange().with_full_mailbox().build();
    let input = a_publish_request().with_payload(another_payload()).build();
    let mut output = Vec::new();

    let handled = exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::PublishAccepted,
            },
            consumed: output.len(),
        }
    );
    assert!(matches!(handled.dispatch_reports.as_slice(), [report]
        if report.message.payload == another_payload()
            && report.full_client_ids == [a_client_id()]
            && report.queued_client_ids.is_empty()
            && report.disconnected_client_ids.is_empty()));
}

#[tokio::test]
async fn a_response_is_appended_without_replacing_existing_output() {
    let exchange = a_protocol_exchange().build();
    let input = a_publish_request().build();
    let mut output = a_response_buffer();
    let original_length = output.len();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output[original_length..]);
    exchange.stop().await;

    assert_eq!(&output[..original_length], a_response_buffer());
    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::PublishAccepted,
            },
            consumed: output.len() - original_length,
        }
    );
}
