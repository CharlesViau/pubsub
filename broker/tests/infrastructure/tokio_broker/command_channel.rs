use crate::fixtures::broker_task::support::*;
use crate::fixtures::message_builder::a_message;
use broker::application::broker_task::Publish;
use broker::domain::message::Reliability;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use tokio::sync::mpsc::error::SendError;
use tokio::sync::mpsc::error::TrySendError;

#[tokio::test]
async fn an_unstarted_full_queue_returns_the_rejected_publication() {
    let (handle, _task) = a_broker_task().with_command_capacity(1).build();
    let _response = admit(&handle, publish(a_payload()));
    let command = Publish {
        message: a_message()
            .with_payload(another_payload())
            .with_reliability(Reliability::Unreliable)
            .build(),
    };

    let result = handle.try_send(command);

    assert!(matches!(
        result,
        Err(TrySendError::Full(Publish { message }))
            if message.topic_id == a_topic_id() && message.payload == another_payload()
                && message.reliability == Reliability::Unreliable
    ));
}

#[tokio::test]
async fn a_dropped_task_returns_the_publication_as_closed() {
    let (handle, task) = a_broker_task().build();
    let command = Publish {
        message: a_message()
            .with_reliability(Reliability::Unreliable)
            .build(),
    };

    drop(task);
    let result = handle.try_send(command);

    assert!(matches!(
        result,
        Err(TrySendError::Closed(Publish { message }))
            if message.topic_id == a_topic_id() && message.payload == a_payload()
                && message.reliability == Reliability::Unreliable
    ));
}

#[tokio::test]
async fn dropping_all_handles_still_replies_to_an_admitted_publication() {
    let (handle, task) = a_broker_task().without_messages().build();
    let response = admit(&handle, publish(a_payload()));

    drop(handle);
    complete(tokio::spawn(task.run())).await;
    let result = complete(response).await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn dropping_all_handles_drains_an_admitted_publication() {
    let (handle, task) = a_broker_task().without_messages().build();
    let _response = admit(&handle, publish(a_payload()));

    drop(handle);
    let mut broker = complete(tokio::spawn(task.run())).await;
    let received = next_delivery(&mut broker);

    assert_eq!(received.payload, a_payload());
}

#[tokio::test]
async fn a_dropped_reply_receiver_does_not_stop_later_replies() {
    let (handle, task) = a_broker_task().without_messages().build();
    let response = admit(&handle, publish(a_payload()));

    drop(response);
    let later_response = admit(&handle, publish(another_payload()));
    drop(handle);
    complete(tokio::spawn(task.run())).await;
    let result = complete(later_response).await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn a_dropped_reply_receiver_preserves_both_publications_in_order() {
    let (handle, task) = a_broker_task().without_messages().build();
    let response = admit(&handle, publish(a_payload()));

    drop(response);
    let _later_response = admit(&handle, publish(another_payload()));
    drop(handle);
    let mut broker = complete(tokio::spawn(task.run())).await;
    let first = next_delivery(&mut broker);
    let second = next_delivery(&mut broker);
    let received_payloads = [first.payload.as_slice(), second.payload.as_slice()];

    assert_eq!(received_payloads, [a_payload(), another_payload()]);
}

#[tokio::test]
async fn a_cloned_handle_receives_a_reply_after_the_original_handle_is_dropped() {
    let (handle, task) = a_broker_task().without_messages().build();
    let remaining_handle = handle.clone();

    drop(handle);
    let response = admit(&remaining_handle, publish(a_payload()));
    drop(remaining_handle);
    complete(tokio::spawn(task.run())).await;
    let result = complete(response).await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn a_cloned_handle_publishes_after_the_original_handle_is_dropped() {
    let (handle, task) = a_broker_task().without_messages().build();
    let remaining_handle = handle.clone();

    drop(handle);
    let _response = admit(&remaining_handle, publish(a_payload()));
    drop(remaining_handle);
    let mut broker = complete(tokio::spawn(task.run())).await;
    let received = next_delivery(&mut broker);

    assert_eq!(received.payload, a_payload());
}

#[tokio::test]
async fn retrying_a_publication_after_a_full_queue_preserves_successful_replies() {
    let (handle, task) = a_broker_task()
        .without_messages()
        .with_command_capacity(1)
        .build();
    let first_response = admit(&handle, publish(a_payload()));
    let Err(TrySendError::Full(rejected)) = handle.try_send(publish(another_payload())) else {
        panic!("the full queue should return the publication for retry");
    };

    let running = tokio::spawn(task.run());
    let first_result = complete(first_response).await;
    let second_response = admit(&handle, rejected);
    drop(handle);
    complete(running).await;
    let second_result = complete(second_response).await;

    assert!(first_result.is_ok());
    assert!(second_result.is_ok());
}

#[tokio::test]
async fn retrying_a_publication_after_a_full_queue_preserves_exactly_two_messages_in_order() {
    let (handle, task) = a_broker_task()
        .without_messages()
        .with_command_capacity(1)
        .build();
    let first_response = admit(&handle, publish(a_payload()));
    let Err(TrySendError::Full(rejected)) = handle.try_send(publish(another_payload())) else {
        panic!("the full queue should return the publication for retry");
    };

    let running = tokio::spawn(task.run());
    let _first_result = complete(first_response).await;
    let _second_response = admit(&handle, rejected);
    drop(handle);
    let mut broker = complete(running).await;
    let first = next_delivery(&mut broker);
    let second = next_delivery(&mut broker);
    let received_payloads = [first.payload.as_slice(), second.payload.as_slice()];
    let next_dispatch = broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let next_message = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(received_payloads, [a_payload(), another_payload()]);
    assert!(next_dispatch.is_none());
    assert!(next_message.is_none());
}

#[tokio::test]
async fn asynchronous_admission_waits_for_capacity_then_preserves_publication_order() {
    let (handle, task) = a_broker_task()
        .without_messages()
        .with_command_capacity(1)
        .build();
    let _first_response = admit(&handle, publish(a_payload()));

    let (was_pending, response, running) = {
        let mut admission = pin!(handle.send(publish(another_payload())));
        let was_pending =
            poll_fn(|context| Poll::Ready(admission.as_mut().poll(context).is_pending())).await;
        let running = tokio::spawn(task.run());
        (was_pending, complete(admission).await, running)
    };
    drop(handle);
    let mut stopped = complete(running).await;
    let result = complete(response).await;
    let deliveries = [next_delivery(&mut stopped), next_delivery(&mut stopped)];

    assert!(was_pending);
    assert!(result.is_ok());
    assert_eq!(
        deliveries.map(|message| message.payload.clone()),
        [a_payload(), another_payload()]
    );
}

#[tokio::test]
async fn asynchronous_admission_returns_the_original_command_when_the_queue_closes() {
    let (handle, task) = a_broker_task().with_command_capacity(1).build();
    let _first_response = admit(&handle, publish(a_payload()));
    let command = Publish {
        message: a_message()
            .with_payload(another_payload())
            .with_reliability(Reliability::Unreliable)
            .build(),
    };
    let mut admission = pin!(handle.send(command));

    let was_pending =
        poll_fn(|context| Poll::Ready(admission.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = admission.await;

    assert!(was_pending);
    assert!(matches!(result, Err(SendError(Publish { message }))
        if message.topic_id == a_topic_id() && message.payload == another_payload()
            && message.reliability == Reliability::Unreliable));
}

#[tokio::test]
async fn cancelling_admission_while_full_does_not_enqueue_the_waiting_command() {
    let (handle, task) = a_broker_task()
        .without_messages()
        .with_command_capacity(1)
        .build();
    let _first_response = admit(&handle, publish(a_payload()));

    let was_pending = {
        let mut admission = pin!(handle.send(publish(another_payload())));
        poll_fn(|context| Poll::Ready(admission.as_mut().poll(context).is_pending())).await
    };
    drop(handle);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let first = next_delivery(&mut stopped);
    let second = stopped.take_next_message_for_client(a_client_id()).unwrap();

    assert!(was_pending);
    assert_eq!(first.payload, a_payload());
    assert!(second.is_none());
}
