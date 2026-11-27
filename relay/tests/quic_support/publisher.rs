use super::fixtures::*;
use broker::commands::{Connect, Publish};
use broker::{PublicationRequester, PublishSubmissionError};
use broker_fixtures::client_connection::an_open_connection;
use communication::quic::ConnectionError;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

#[tokio::test]
async fn reliable_overflow_closes_the_recipient_before_the_publication_reply() {
    let connection = a_connection_pair().await;
    let (publisher, task) = a_paused_broker()
        .with_connection(&connection)
        .with_full_mailbox()
        .build();
    let running = tokio::spawn(task.run());

    let reports = complete(publisher.request_publish(a_client_id(), a_message()))
        .await
        .unwrap()
        .unwrap();
    let closed_before_reply = connection.server.ensure_open().err();
    let peer_closed = complete(connection.client.closed()).await;
    drop(publisher);
    complete(running).await.unwrap();
    connection.close().await;

    assert_eq!(reports[0].full_client_ids, [a_client_id()]);
    assert!(matches!(
        closed_before_reply,
        Some(ConnectionError::LocallyClosed)
    ));
    assert!(
        matches!(peer_closed, ConnectionError::ApplicationClosed(reason)
        if reason.error_code == protocol::RESYNCHRONIZATION_REQUIRED_CODE.into())
    );
}

#[tokio::test]
async fn cancelling_an_admitted_publication_still_notifies_its_recipient() {
    let connection = a_connection_pair().await;
    let (publisher, task) = a_paused_broker().with_connection(&connection).build();

    let completed_immediately =
        is_ready(publisher.request_publish(a_client_id(), a_message())).await;
    drop(publisher);
    let mut stopped = complete(task.run()).await;
    let notified = is_ready(connection.delivery_ready()).await;
    let delivered = stopped
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();
    connection.close().await;

    assert!(!completed_immediately);
    assert!(notified);
    assert_eq!(delivered.payload(), a_message().payload());
}

#[tokio::test]
async fn readiness_is_available_when_the_publication_reply_arrives() {
    let connection = a_connection_pair().await;
    let (publisher, task) = a_paused_broker().with_connection(&connection).build();
    let running = tokio::spawn(task.run());

    let reports = complete(publisher.request_publish(a_client_id(), a_message()))
        .await
        .unwrap()
        .unwrap();
    let notified = is_ready(connection.delivery_ready()).await;
    drop(publisher);
    complete(running).await.unwrap();
    connection.close().await;

    assert!(notified);
    assert_eq!(reports[0].queued_client_ids, [a_client_id()]);
}

#[tokio::test]
async fn an_internal_publication_notifies_the_recipient_before_its_reply() {
    let connection = a_connection_pair().await;
    let (publisher, task) = a_paused_broker().with_connection(&connection).build();
    let running = tokio::spawn(task.run());

    let reports = request(
        &publisher,
        Publish {
            message: a_message(),
        },
    )
    .await
    .unwrap();
    let notified = is_ready(connection.delivery_ready()).await;
    drop(publisher);
    complete(running).await.unwrap();
    connection.close().await;

    assert!(notified);
    assert_eq!(reports[0].queued_client_ids, [a_client_id()]);
}

#[tokio::test]
async fn a_full_command_queue_rejects_the_publication_without_notification() {
    let connection = a_connection_pair().await;
    let (publisher, _task) = a_paused_broker().with_connection(&connection).build();
    let _pending = publisher
        .try_send(Connect {
            client_id: a_client_id(),
            role: broker::ClientRole::Player,
            max_pending_messages: capacity_for_two().get(),
            connection: an_open_connection(),
        })
        .unwrap();

    let result = complete(publisher.request_publish(a_client_id(), a_message())).await;
    let notified = is_ready(connection.delivery_ready()).await;
    connection.close().await;

    assert!(matches!(
        result,
        Err(PublishSubmissionError::CommandQueueFull(_))
    ));
    assert!(!notified);
}

#[tokio::test]
async fn a_closed_broker_rejects_the_publication() {
    let (publisher, task) = a_paused_broker().build();

    drop(task);
    let result = complete(publisher.request_publish(a_client_id(), a_message())).await;

    assert!(matches!(
        result,
        Err(PublishSubmissionError::BrokerClosed(_))
    ));
}

#[tokio::test]
async fn a_lost_reply_reports_an_unknown_publication_outcome() {
    let (publisher, task) = a_paused_broker().build();
    let mut publication = pin!(publisher.request_publish(a_client_id(), a_message()));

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

#[tokio::test]
async fn cancelling_an_admitted_overflow_still_closes_the_full_recipient() {
    let connection = a_connection_pair().await;
    let (publisher, task) = a_paused_broker()
        .with_connection(&connection)
        .with_full_mailbox()
        .build();

    let completed_immediately =
        is_ready(publisher.request_publish(a_client_id(), a_message())).await;
    drop(publisher);
    complete(task.run()).await;
    let peer_closed = complete(connection.client.closed()).await;
    connection.close().await;

    assert!(!completed_immediately);
    assert!(
        matches!(peer_closed, ConnectionError::ApplicationClosed(reason)
        if reason.error_code == protocol::RESYNCHRONIZATION_REQUIRED_CODE.into())
    );
}
