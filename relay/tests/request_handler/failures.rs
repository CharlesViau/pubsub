use crate::fixtures::broker::take_delivery_payloads;
use crate::fixtures::broker_task::support::complete;
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::another_payload;
use crate::fixtures::request_handler::*;
use crate::fixtures::topic::capacity_for_one_message;
use crate::request_handler::HandleRequestError;
use protocol::DecodeError;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

#[tokio::test]
async fn an_incomplete_request_changes_neither_output_nor_mailboxes() {
    let exchange = a_publication_exchange().build();
    let input = an_incomplete_publication_request();
    let mut output = a_response_buffer();

    let result = exchange.handle(&input, &mut output).await;
    let mut stopped = exchange.stop().await;
    let received = stopped.take_next_message_for_client(a_client_id()).unwrap();

    assert!(matches!(result, Ok(None)));
    assert_eq!(output, a_response_buffer());
    assert!(received.is_none());
}

#[tokio::test]
async fn a_malformed_request_changes_neither_output_nor_mailboxes() {
    let exchange = a_publication_exchange().build();
    let input = a_malformed_request();
    let mut output = a_response_buffer();

    let result = exchange.handle(&input, &mut output).await;
    let mut stopped = exchange.stop().await;
    let received = stopped.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(
        result.err(),
        Some(HandleRequestError::Decode(
            DecodeError::InvalidLength.into()
        ))
    );
    assert_eq!(output, a_response_buffer());
    assert!(received.is_none());
}

#[tokio::test]
async fn nonrequest_packets_are_rejected_without_publishing_or_changing_output() {
    let exchange = a_publication_exchange().build();
    let inputs = nonrequest_frames();
    let mut output = a_response_buffer();
    let mut results = Vec::new();

    for input in inputs {
        results.push(exchange.handle(&input, &mut output).await);
    }
    let mut stopped = exchange.stop().await;
    let received = stopped.take_next_message_for_client(a_client_id()).unwrap();

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(HandleRequestError::UnexpectedRequest)))
    );
    assert_eq!(output, a_response_buffer());
    assert!(received.is_none());
}

#[tokio::test]
async fn a_full_command_channel_returns_an_explicit_rejection_without_publishing() {
    let (handler, task) = a_publication_exchange_with_a_full_command_queue();
    let input = a_publish_request().build();
    let mut output = a_response_buffer();

    let result = handle_publication(&handler, &input, &mut output).await;
    drop(handler);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let deliveries =
        take_delivery_payloads(&mut stopped, a_client_id(), capacity_for_one_message() + 1)
            .unwrap();

    assert!(result.is_ok());
    assert!(matches!(
        decode_frame(&output[a_response_buffer().len()..])
            .frame
            .packet,
        protocol::Packet::PublishRejected(protocol::PublishRejection::BrokerBusy)
    ));
    assert_eq!(deliveries, [Some(another_payload().to_vec()), None]);
}

#[tokio::test]
async fn a_closed_broker_rejects_the_request_without_a_wire_response() {
    let handler = a_closed_publication_handler();
    let input = a_publish_request().build();
    let mut output = a_response_buffer();

    let result = handle_publication(&handler, &input, &mut output).await;

    assert!(matches!(result, Err(HandleRequestError::BrokerClosed)));
    assert_eq!(output, a_response_buffer());
}

#[tokio::test]
async fn a_lost_broker_reply_is_reported_without_a_wire_response() {
    let (handler, task) = a_paused_publication_exchange();
    let input = a_publish_request().build();
    let mut output = a_response_buffer();

    let (was_pending, result) = {
        let mut request = pin!(handle_publication(&handler, &input, &mut output));
        let was_pending =
            poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
        drop(task);
        (was_pending, request.await)
    };

    assert!(was_pending);
    assert!(matches!(result, Err(HandleRequestError::ReplyLost)));
    assert_eq!(output, a_response_buffer());
}
