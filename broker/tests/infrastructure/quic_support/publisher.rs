use super::super::notifications::DeliveryNotifications;
use super::super::publisher::NotifyingPublisher;
use super::fixtures::*;
use crate::application::broker_task::Connect;
use crate::application::publisher::{MessagePublisher, PublishSubmissionError};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

#[tokio::test]
async fn cancelling_an_admitted_publication_still_notifies_its_recipient() {
    let (handle, task) = a_paused_broker();
    let notifications = DeliveryNotifications::default();
    let readiness = notifications.register(a_client_id());
    let publisher = NotifyingPublisher::new(handle, notifications);

    let completed_immediately = is_ready(publisher.publish(a_message())).await;
    drop(publisher);
    let mut stopped = complete(task.run()).await;
    let notified = is_ready(readiness.notified()).await;
    let delivered = stopped
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();

    assert!(!completed_immediately);
    assert!(notified);
    assert_eq!(delivered.payload, a_message().payload);
}

#[tokio::test]
async fn readiness_is_available_when_the_publication_reply_arrives() {
    let (handle, task) = a_paused_broker();
    let notifications = DeliveryNotifications::default();
    let readiness = notifications.register(a_client_id());
    let publisher = NotifyingPublisher::new(handle, notifications);
    let running = tokio::spawn(task.run());

    let reports = complete(publisher.publish(a_message()))
        .await
        .unwrap()
        .unwrap();
    let notified = is_ready(readiness.notified()).await;
    drop(publisher);
    complete(running).await.unwrap();

    assert!(notified);
    assert_eq!(reports[0].queued_client_ids, [a_client_id()]);
}

#[tokio::test]
async fn a_full_command_queue_rejects_the_publication_without_notification() {
    let (handle, _task) = a_paused_broker();
    let _pending = handle
        .try_send(Connect {
            client_id: a_client_id(),
            max_pending_messages: capacity_for_two().get(),
        })
        .unwrap();
    let notifications = DeliveryNotifications::default();
    let readiness = notifications.register(a_client_id());
    let publisher = NotifyingPublisher::new(handle, notifications);

    let result = complete(publisher.publish(a_message())).await;
    let notified = is_ready(readiness.notified()).await;

    assert!(matches!(
        result,
        Err(PublishSubmissionError::CommandQueueFull)
    ));
    assert!(!notified);
}

#[tokio::test]
async fn a_closed_broker_rejects_the_publication() {
    let (handle, task) = a_paused_broker();
    let publisher = NotifyingPublisher::new(handle, DeliveryNotifications::default());

    drop(task);
    let result = complete(publisher.publish(a_message())).await;

    assert!(matches!(result, Err(PublishSubmissionError::BrokerClosed)));
}

#[tokio::test]
async fn a_lost_reply_reports_an_unknown_publication_outcome() {
    let (handle, task) = a_paused_broker();
    let publisher = NotifyingPublisher::new(handle, DeliveryNotifications::default());
    let mut publication = pin!(publisher.publish(a_message()));

    let was_pending =
        poll_fn(|context| Poll::Ready(publication.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = complete(publication).await;

    assert!(was_pending);
    assert!(matches!(
        result,
        Err(PublishSubmissionError::OutcomeUnknown)
    ));
}
