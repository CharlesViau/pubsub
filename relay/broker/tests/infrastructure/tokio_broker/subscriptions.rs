use crate::fixtures::broker::a_service_broker;
use crate::fixtures::broker_task::support::complete;
use crate::fixtures::broker_task::{a_broker_task, a_full_subscription_channel};
use crate::fixtures::client::a_client_id;
use crate::fixtures::topic::{a_topic_id, another_topic_id};
use broker::application::subscriptions::{SubscriptionManager, SubscriptionSubmissionError};
use broker::domain::subscription_error::SubscriptionError;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::time::timeout;

const SUBMISSION_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn subscribing_twice_reports_only_the_first_membership_change() {
    let running = a_broker_task()
        .with_broker(a_service_broker().without_subscriptions())
        .build_running();

    let results = [
        complete(running.handle().subscribe(a_client_id(), a_topic_id())).await,
        complete(running.handle().subscribe(a_client_id(), a_topic_id())).await,
    ];
    complete(running.shutdown()).await;

    assert_eq!(results, [Ok(true), Ok(false)]);
}

#[tokio::test]
async fn unsubscribing_twice_reports_only_the_first_membership_change() {
    let running = a_broker_task()
        .with_broker(a_service_broker())
        .build_running();

    let results = [
        complete(running.handle().unsubscribe(a_client_id(), a_topic_id())).await,
        complete(running.handle().unsubscribe(a_client_id(), a_topic_id())).await,
    ];
    complete(running.shutdown()).await;

    assert_eq!(results, [Ok(true), Ok(false)]);
}

#[tokio::test]
async fn subscribing_to_an_unknown_topic_preserves_the_domain_error() {
    let running = a_broker_task()
        .with_broker(a_service_broker())
        .build_running();

    let result = complete(
        running
            .handle()
            .subscribe(a_client_id(), another_topic_id()),
    )
    .await;
    complete(running.shutdown()).await;

    assert_eq!(
        result,
        Err(SubscriptionError::TopicNotRegistered(another_topic_id()))
    );
}

#[tokio::test]
async fn unsubscribing_from_an_unknown_topic_preserves_the_domain_error() {
    let running = a_broker_task()
        .with_broker(a_service_broker())
        .build_running();

    let result = complete(
        running
            .handle()
            .unsubscribe(a_client_id(), another_topic_id()),
    )
    .await;
    complete(running.shutdown()).await;

    assert_eq!(
        result,
        Err(SubscriptionError::TopicNotRegistered(another_topic_id()))
    );
}

#[tokio::test]
async fn a_player_cannot_subscribe_through_the_subscription_manager() {
    let running = a_broker_task().build_running();

    let result = complete(running.handle().subscribe(a_client_id(), a_topic_id())).await;
    complete(running.shutdown()).await;

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[tokio::test]
async fn a_player_cannot_unsubscribe_through_the_subscription_manager() {
    let running = a_broker_task().build_running();

    let result = complete(running.handle().unsubscribe(a_client_id(), a_topic_id())).await;
    complete(running.shutdown()).await;

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[tokio::test]
async fn subscribing_reports_a_full_command_queue_without_waiting_for_capacity() {
    let (handle, _task) = a_full_subscription_channel();

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.subscribe(a_client_id(), a_topic_id()),
    )
    .await
    .expect("subscription admission timed out");

    assert_eq!(result, Err(SubscriptionSubmissionError::CommandQueueFull));
}

#[tokio::test]
async fn unsubscribing_reports_a_full_command_queue_without_waiting_for_capacity() {
    let (handle, _task) = a_full_subscription_channel();

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.unsubscribe(a_client_id(), a_topic_id()),
    )
    .await
    .expect("subscription admission timed out");

    assert_eq!(result, Err(SubscriptionSubmissionError::CommandQueueFull));
}

#[tokio::test]
async fn subscribing_reports_a_closed_broker() {
    let (handle, task) = a_broker_task().build();
    drop(task);

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.subscribe(a_client_id(), a_topic_id()),
    )
    .await
    .expect("subscription admission timed out");

    assert_eq!(result, Err(SubscriptionSubmissionError::BrokerClosed));
}

#[tokio::test]
async fn unsubscribing_reports_a_closed_broker() {
    let (handle, task) = a_broker_task().build();
    drop(task);

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.unsubscribe(a_client_id(), a_topic_id()),
    )
    .await
    .expect("subscription admission timed out");

    assert_eq!(result, Err(SubscriptionSubmissionError::BrokerClosed));
}

#[tokio::test]
async fn subscribing_reports_an_unknown_outcome_when_the_reply_is_lost() {
    let (handle, task) = a_broker_task().build();
    let mut request = pin!(handle.subscribe(a_client_id(), a_topic_id()));

    let was_pending =
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = timeout(SUBMISSION_TIMEOUT, request)
        .await
        .expect("subscription response timed out");

    assert!(was_pending);
    assert_eq!(result, Err(SubscriptionSubmissionError::OutcomeUnknown));
}

#[tokio::test]
async fn unsubscribing_reports_an_unknown_outcome_when_the_reply_is_lost() {
    let (handle, task) = a_broker_task().build();
    let mut request = pin!(handle.unsubscribe(a_client_id(), a_topic_id()));

    let was_pending =
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = timeout(SUBMISSION_TIMEOUT, request)
        .await
        .expect("subscription response timed out");

    assert!(was_pending);
    assert_eq!(result, Err(SubscriptionSubmissionError::OutcomeUnknown));
}
