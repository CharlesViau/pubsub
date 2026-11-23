use crate::fixtures::broker_task::support::complete;
use crate::fixtures::broker_task::{a_broker_task, a_full_subscription_channel};
use crate::fixtures::client::a_client_id;
use crate::fixtures::publication_permissions::{SERVICE, a_controlled_broker};
use crate::fixtures::topic::a_topic_id;
use broker::application::publication_permissions::{
    PermissionSubmissionError, PublicationPermissionManager,
};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::time::timeout;

const SUBMISSION_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn granting_twice_reports_only_the_first_permission_change() {
    let running = a_broker_task()
        .with_broker(a_controlled_broker())
        .build_running();

    let results = [
        complete(
            running
                .handle()
                .grant_publication(SERVICE, a_client_id(), a_topic_id()),
        )
        .await,
        complete(
            running
                .handle()
                .grant_publication(SERVICE, a_client_id(), a_topic_id()),
        )
        .await,
    ];
    complete(running.shutdown()).await;

    assert_eq!(results, [Ok(true), Ok(false)]);
}

#[tokio::test]
async fn revoking_twice_reports_only_the_first_permission_change() {
    let running = a_broker_task()
        .with_broker(a_controlled_broker())
        .build_running();
    complete(
        running
            .handle()
            .grant_publication(SERVICE, a_client_id(), a_topic_id()),
    )
    .await
    .unwrap();

    let results = [
        complete(
            running
                .handle()
                .revoke_publication(SERVICE, a_client_id(), a_topic_id()),
        )
        .await,
        complete(
            running
                .handle()
                .revoke_publication(SERVICE, a_client_id(), a_topic_id()),
        )
        .await,
    ];
    complete(running.shutdown()).await;

    assert_eq!(results, [Ok(true), Ok(false)]);
}

#[tokio::test]
async fn granting_reports_a_full_command_queue_without_waiting_for_capacity() {
    let (handle, _task) = a_full_subscription_channel();

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.grant_publication(SERVICE, a_client_id(), a_topic_id()),
    )
    .await
    .expect("permission admission timed out");

    assert_eq!(result, Err(PermissionSubmissionError::CommandQueueFull));
}

#[tokio::test]
async fn revoking_reports_a_full_command_queue_without_waiting_for_capacity() {
    let (handle, _task) = a_full_subscription_channel();

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.revoke_publication(SERVICE, a_client_id(), a_topic_id()),
    )
    .await
    .expect("permission admission timed out");

    assert_eq!(result, Err(PermissionSubmissionError::CommandQueueFull));
}

#[tokio::test]
async fn granting_reports_a_closed_broker() {
    let (handle, task) = a_broker_task().build();
    drop(task);

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.grant_publication(SERVICE, a_client_id(), a_topic_id()),
    )
    .await
    .expect("permission admission timed out");

    assert_eq!(result, Err(PermissionSubmissionError::BrokerClosed));
}

#[tokio::test]
async fn revoking_reports_a_closed_broker() {
    let (handle, task) = a_broker_task().build();
    drop(task);

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.revoke_publication(SERVICE, a_client_id(), a_topic_id()),
    )
    .await
    .expect("permission admission timed out");

    assert_eq!(result, Err(PermissionSubmissionError::BrokerClosed));
}

#[tokio::test]
async fn granting_reports_an_unknown_outcome_when_the_reply_is_lost() {
    let (handle, task) = a_broker_task().build();
    let mut request = pin!(handle.grant_publication(SERVICE, a_client_id(), a_topic_id()));

    let was_pending =
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = timeout(SUBMISSION_TIMEOUT, request)
        .await
        .expect("permission response timed out");

    assert!(was_pending);
    assert_eq!(result, Err(PermissionSubmissionError::OutcomeUnknown));
}

#[tokio::test]
async fn revoking_reports_an_unknown_outcome_when_the_reply_is_lost() {
    let (handle, task) = a_broker_task().build();
    let mut request = pin!(handle.revoke_publication(SERVICE, a_client_id(), a_topic_id()));

    let was_pending =
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = timeout(SUBMISSION_TIMEOUT, request)
        .await
        .expect("permission response timed out");

    assert!(was_pending);
    assert_eq!(result, Err(PermissionSubmissionError::OutcomeUnknown));
}
