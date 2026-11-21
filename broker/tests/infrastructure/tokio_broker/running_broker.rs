use crate::fixtures::broker_task::support::*;
use broker::application::broker_task::{BrokerCommand, Publish};
use broker::{Broker, BrokerJoinError};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::timeout;

#[tokio::test]
async fn shutdown_closes_admission_even_when_a_cloned_handle_is_retained() {
    let running = a_broker_task().build_running();
    let retained_handle = running.handle().clone();

    complete(running.shutdown()).await;
    let rejected = retained_handle.try_send(publish(a_payload()));

    assert!(matches!(
        rejected,
        Err(TrySendError::Closed(Publish { message }))
            if message.topic_id == a_topic_id() && message.payload == a_payload()
    ));
}

#[tokio::test]
async fn shutdown_drains_a_full_command_queue_in_order_without_duplicates() {
    let running = a_broker_task()
        .without_messages()
        .with_command_capacity(2)
        .build_running();
    let _first_response = admit(running.handle(), publish(a_payload()));
    let _second_response = admit(running.handle(), publish(another_payload()));

    let mut broker = complete(running.shutdown()).await;
    let first = next_delivery(&mut broker);
    let second = next_delivery(&mut broker);
    let received = [first.payload.as_slice(), second.payload.as_slice()];
    let next_dispatch = broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let next_message = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(received, [a_payload(), another_payload()]);
    assert!(next_dispatch.is_none());
    assert!(next_message.is_none());
}

#[tokio::test]
async fn shutdown_executes_an_admitted_command_after_its_reply_is_dropped() {
    let running = a_broker_task().without_messages().build_running();
    let response = admit(running.handle(), publish(a_payload()));

    drop(response);
    let mut broker = complete(running.shutdown()).await;
    let received = next_delivery(&mut broker);

    assert_eq!(received.payload, a_payload());
}

#[tokio::test]
async fn shutdown_still_replies_to_an_accepted_publication() {
    let running = a_broker_task().without_messages().build_running();
    let response = admit(running.handle(), publish(a_payload()));

    complete(running.shutdown()).await;
    let result = complete(response).await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn dropping_the_owner_drains_commands_and_closes_retained_handles() {
    let running = a_broker_task().without_messages().build_running();
    let retained_handle = running.handle().clone();
    let response = admit(&retained_handle, publish(a_payload()));

    drop(running);
    let result = complete(response).await;
    let rejected = retained_handle.try_send(publish(another_payload()));
    drop(retained_handle);

    assert!(result.is_ok());
    assert!(matches!(
        rejected,
        Err(TrySendError::Closed(Publish { message }))
            if message.topic_id == a_topic_id() && message.payload == another_payload()
    ));
}

#[tokio::test]
async fn wait_reports_a_panicked_broker_task() {
    let mut running = a_broker_task().build_running();
    let _response = admit(running.handle(), PanicCommand);

    let result = timeout(Duration::from_secs(5), running.wait())
        .await
        .expect("the task should finish after panicking");
    drop(running);

    assert!(matches!(result, Err(BrokerJoinError::Task(error)) if error.is_panic()));
}

#[tokio::test]
async fn shutdown_reports_a_panicked_broker_task() {
    let running = a_broker_task().build_running();
    let _response = admit(running.handle(), PanicCommand);

    let result = timeout(Duration::from_secs(5), running.shutdown())
        .await
        .expect("shutdown should finish after the task panics");

    assert!(matches!(result, Err(BrokerJoinError::Task(error)) if error.is_panic()));
}

#[tokio::test]
async fn a_completed_wait_cannot_be_joined_again() {
    let mut running = a_broker_task().build_running();
    let _response = admit(running.handle(), PanicCommand);
    let _ = timeout(Duration::from_secs(5), running.wait())
        .await
        .expect("the first wait completes");

    let result = timeout(Duration::from_secs(5), running.wait())
        .await
        .expect("the second wait completes");
    drop(running);

    assert!(matches!(result, Err(BrokerJoinError::AlreadyJoined)));
}

#[tokio::test]
async fn shutdown_after_a_completed_wait_reports_already_joined() {
    let mut running = a_broker_task().build_running();
    let _response = admit(running.handle(), PanicCommand);
    let _ = timeout(Duration::from_secs(5), running.wait())
        .await
        .expect("the first wait completes");

    let result = timeout(Duration::from_secs(5), running.shutdown())
        .await
        .expect("shutdown completes");

    assert!(matches!(result, Err(BrokerJoinError::AlreadyJoined)));
}

#[tokio::test]
async fn cancelling_a_pending_wait_keeps_shutdown_functional() {
    let mut running = a_broker_task().without_messages().build_running();

    let was_pending = {
        let mut waiting = pin!(running.wait());
        poll_fn(|context| Poll::Ready(waiting.as_mut().poll(context).is_pending())).await
    };
    let _response = admit(running.handle(), publish(a_payload()));
    let mut broker = complete(running.shutdown()).await;
    let received = next_delivery(&mut broker);

    assert!(was_pending);
    assert_eq!(received.payload, a_payload());
}

#[derive(Debug)]
struct PanicCommand;

impl BrokerCommand for PanicCommand {
    type Output = ();

    fn execute(self, _broker: &mut Broker) {
        panic!("intentional broker task panic");
    }
}
