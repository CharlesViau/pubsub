use crate::fixtures::broker_task::support::complete;
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::payload::a_payload;
use crate::fixtures::protocol_handler::subscriptions::*;
use crate::fixtures::protocol_handler::{
    a_malformed_request, a_protocol_exchange, a_publish_request, a_response_buffer,
    nonrequest_frames,
};
use crate::fixtures::topic::a_topic_id;
use broker::infrastructure::protocol_handler::{HandlePublishError, HandleSubscriptionError};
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
        Err(HandleSubscriptionError::Decode(DecodeError::InvalidLength))
    );
    assert_eq!(output, a_response_buffer());
    assert_eq!(
        deliveries,
        [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
    );
}

#[tokio::test]
async fn other_packets_neither_publish_nor_change_subscriptions_or_output() {
    let exchange = a_subscription_exchange().build();
    let inputs = nonrequest_frames()
        .into_iter()
        .chain([a_publish_request().build()]);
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
            .all(|result| matches!(result, Err(HandleSubscriptionError::UnexpectedPacket)))
    );
    assert_eq!(output, a_response_buffer());
    assert!(pending.iter().all(Option::is_none));
    assert_eq!(
        deliveries,
        [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
    );
}

#[tokio::test]
async fn a_full_command_queue_preserves_subscriptions_without_a_wire_response() {
    let (handler, task) = a_full_subscription_exchange();
    let input = an_unsubscribe_request().build();
    let mut output = a_response_buffer();

    let result = handle_subscription(&handler, &input, &mut output).await;
    drop(handler);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(result, Err(HandleSubscriptionError::CommandQueueFull));
    assert_eq!(output, a_response_buffer());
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

    assert_eq!(result, Err(HandleSubscriptionError::BrokerClosed));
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
    assert_eq!(result, Err(HandleSubscriptionError::ReplyLost));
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

#[tokio::test]
async fn the_publish_handler_rejects_subscription_requests_without_changing_state() {
    let exchange = a_protocol_exchange().build();
    let inputs = [
        a_subscribe_request().build(),
        an_unsubscribe_request().build(),
    ];
    let mut output = a_response_buffer();
    let mut results = Vec::new();

    for input in inputs {
        results.push(exchange.handle(&input, &mut output).await);
    }
    let mut stopped = exchange.stop().await;
    let pending = stopped.take_next_message_for_client(a_client_id()).unwrap();
    let subscription_remained = stopped.unsubscribe(a_client_id(), a_topic_id()).unwrap();

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(HandlePublishError::UnexpectedPacket)))
    );
    assert_eq!(output, a_response_buffer());
    assert!(pending.is_none());
    assert!(subscription_remained);
}
