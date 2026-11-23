use crate::fixtures::broker_task::support::complete;
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::payload::a_payload;
use crate::fixtures::request_handler::subscriptions::*;
use crate::fixtures::request_handler::{a_malformed_request, a_response_buffer, nonrequest_frames};
use crate::request_handler::HandleRequestError;
use protocol::DecodeError;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

#[tokio::test]
async fn an_incomplete_subscribe_changes_neither_subscriptions_nor_output() {
    let exchange = a_subscription_exchange().without_subscriptions().build();
    let input = a_subscribe_request().build_incomplete();
    let mut output = a_response_buffer();

    let result = exchange.handle(&input, &mut output).await;
    let mut stopped = exchange.stop().await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(result, Ok(None));
    assert_eq!(output, a_response_buffer());
    assert_eq!(deliveries, [None, None]);
}

#[tokio::test]
async fn an_incomplete_unsubscribe_preserves_subscriptions_and_output() {
    let exchange = a_subscription_exchange().build();
    let input = an_unsubscribe_request().build_incomplete();
    let mut output = a_response_buffer();

    let result = exchange.handle(&input, &mut output).await;
    let mut stopped = exchange.stop().await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(result, Ok(None));
    assert_eq!(output, a_response_buffer());
    assert_eq!(
        deliveries,
        [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
    );
}

#[tokio::test]
async fn a_malformed_subscription_frame_preserves_subscriptions_and_output() {
    let exchange = a_subscription_exchange().build();
    let input = a_malformed_request();
    let mut output = a_response_buffer();

    let result = exchange.handle(&input, &mut output).await;
    let mut stopped = exchange.stop().await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(
        result,
        Err(HandleRequestError::Decode(
            DecodeError::InvalidLength.into()
        ))
    );
    assert_eq!(output, a_response_buffer());
    assert_eq!(
        deliveries,
        [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
    );
}

#[tokio::test]
async fn nonrequest_packets_neither_publish_nor_change_subscriptions_or_output() {
    let exchange = a_subscription_exchange().build();
    let inputs = nonrequest_frames();
    let mut output = a_response_buffer();
    let mut results = Vec::new();

    for input in inputs {
        results.push(exchange.handle(&input, &mut output).await);
    }
    let mut stopped = exchange.stop().await;
    let pending = [a_client_id(), another_client_id()]
        .map(|client_id| stopped.take_next_message_for_client(client_id).unwrap());
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(HandleRequestError::UnexpectedRequest)))
    );
    assert_eq!(output, a_response_buffer());
    assert!(pending.iter().all(Option::is_none));
    assert_eq!(
        deliveries,
        [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
    );
}

#[tokio::test]
async fn a_full_command_queue_returns_a_rejection_and_preserves_subscriptions() {
    let (handler, task) = a_subscription_exchange_with_a_full_command_queue();
    let input = an_unsubscribe_request().build();
    let mut output = a_response_buffer();

    let result = handle_subscription(&handler, &input, &mut output).await;
    drop(handler);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert!(result.is_ok());
    assert!(matches!(
        crate::fixtures::request_handler::decode_frame(&output[a_response_buffer().len()..])
            .frame
            .packet,
        protocol::Packet::UnsubscribeRejected(protocol::SubscriptionRejection::BrokerBusy)
    ));
    assert_eq!(
        deliveries,
        [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
    );
}

#[tokio::test]
async fn a_closed_broker_returns_no_wire_response() {
    let handler = a_closed_subscription_handler();
    let input = a_subscribe_request().build();
    let mut output = a_response_buffer();

    let result = handle_subscription(&handler, &input, &mut output).await;

    assert_eq!(result, Err(HandleRequestError::BrokerClosed));
    assert_eq!(output, a_response_buffer());
}

#[tokio::test]
async fn a_lost_subscription_reply_returns_no_wire_response() {
    let (handler, task) = a_paused_subscription_exchange();
    let input = an_unsubscribe_request().build();
    let mut output = a_response_buffer();

    let (was_pending, result) = {
        let mut request = pin!(handle_subscription(&handler, &input, &mut output));
        let was_pending =
            poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
        drop(task);
        (was_pending, request.await)
    };

    assert!(was_pending);
    assert_eq!(result, Err(HandleRequestError::ReplyLost));
    assert_eq!(output, a_response_buffer());
}

#[tokio::test]
async fn cancellation_after_admission_keeps_the_unsubscribe_without_a_response() {
    let (handler, task) = a_paused_subscription_exchange();
    let mut output = a_response_buffer();

    let was_pending = {
        let input = an_unsubscribe_request().build();
        let mut request = pin!(handle_subscription(&handler, &input, &mut output));
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await
    };
    drop(handler);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert!(was_pending);
    assert_eq!(output, a_response_buffer());
    assert_eq!(deliveries, [None, Some(a_payload().to_vec())]);
}
