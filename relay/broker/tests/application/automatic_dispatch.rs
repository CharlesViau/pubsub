use crate::fixtures::broker::{a_broker, a_broker_with_a_full_mailbox, take_delivery_payloads};
use crate::fixtures::broker_task::support::*;
use crate::fixtures::client::another_client_id;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::topic::{
    another_topic_id, capacity_for_one_message, capacity_for_two_messages,
};
use broker::commands::TakeNextMessageForClient;
use broker::domain::client_registry::ClientNotConnected;
use broker::domain::topic_registry::error::PublishError;
use std::sync::Arc;

#[tokio::test]
async fn publishing_delivers_to_a_subscriber_without_an_explicit_dispatch() {
    let broker = start_broker(a_broker_task().without_messages());

    broker.request(publish(a_payload())).await.unwrap();
    let received = broker
        .request(TakeNextMessageForClient {
            client_id: a_client_id(),
        })
        .await
        .unwrap();
    broker.stop().await;

    assert!(matches!(received, Some(message) if message.payload() == a_payload()));
}

#[tokio::test]
async fn publishing_reports_older_queued_messages_before_the_new_publication() {
    let broker = start_broker(a_broker_task().without_dispatched_messages());

    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;
    let payloads: Vec<_> = reports
        .iter()
        .map(|report| report.message.payload())
        .collect();

    assert_eq!(payloads, [another_payload(), a_payload()]);
}

#[tokio::test]
async fn publishing_delivers_the_backlog_and_new_message_once_in_fifo_order() {
    let broker = start_broker(a_broker_task().without_dispatched_messages());

    broker.request(publish(a_payload())).await.unwrap();
    let mut stopped = broker.stop().await;
    let deliveries =
        take_delivery_payloads(&mut stopped, a_client_id(), capacity_for_two_messages() + 1)
            .unwrap();

    assert_eq!(
        deliveries,
        [
            Some(another_payload().to_vec()),
            Some(a_payload().to_vec()),
            None
        ]
    );
}

#[tokio::test]
async fn publishing_drains_the_entire_same_topic_backlog() {
    let broker = start_broker(a_broker_task().without_dispatched_messages());

    broker.request(publish(a_payload())).await.unwrap();
    let mut stopped = broker.stop().await;
    let remaining = stopped.dispatch_next_topic_message(a_topic_id()).unwrap();

    assert!(remaining.is_none());
}

#[tokio::test]
async fn publishing_leaves_another_topics_backlog_untouched() {
    let broker = start_broker(
        a_broker_task().with_broker(
            a_broker().without_messages().with_pending_message(
                a_message()
                    .with_topic_id(another_topic_id())
                    .with_payload(another_payload())
                    .build(),
            ),
        ),
    );

    broker.request(publish(a_payload())).await.unwrap();
    let mut stopped = broker.stop().await;
    let remaining = stopped
        .dispatch_next_topic_message(another_topic_id())
        .unwrap();

    assert!(matches!(remaining, Some(report)
        if report.message.topic_id() == another_topic_id() && report.message.payload() == another_payload()));
}

#[tokio::test]
async fn publishing_reports_the_full_subscriber_and_the_recipient_that_accepted_the_message() {
    let broker = start_broker(
        a_broker_task().with_broker(a_broker_with_a_full_mailbox().without_pending_messages()),
    );

    let reports = broker.request(publish(another_payload())).await.unwrap();
    broker.stop().await;

    assert!(matches!(reports.as_slice(), [report]
        if report.full_client_ids == [a_client_id()]
            && report.queued_client_ids == [another_client_id()]
            && report.disconnected_client_ids.is_empty()));
}

#[tokio::test]
async fn automatic_reliable_dispatch_disconnects_the_subscriber_with_a_full_mailbox() {
    let broker = start_broker(
        a_broker_task().with_broker(a_broker_with_a_full_mailbox().without_pending_messages()),
    );

    broker.request(publish(another_payload())).await.unwrap();
    let received = broker
        .request(TakeNextMessageForClient {
            client_id: a_client_id(),
        })
        .await;
    broker.stop().await;

    assert!(matches!(received, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[tokio::test]
async fn a_full_subscriber_does_not_prevent_automatic_delivery_to_another_client() {
    let broker = start_broker(
        a_broker_task().with_broker(a_broker_with_a_full_mailbox().without_pending_messages()),
    );

    broker.request(publish(another_payload())).await.unwrap();
    let mut stopped = broker.stop().await;
    let deliveries = take_delivery_payloads(
        &mut stopped,
        another_client_id(),
        capacity_for_two_messages() + 1,
    )
    .unwrap();

    assert_eq!(
        deliveries,
        [
            Some(a_payload().to_vec()),
            Some(another_payload().to_vec()),
            None
        ]
    );
}

#[tokio::test]
async fn publishing_reports_disconnected_subscribers_without_blocking_connected_ones() {
    let broker = start_broker(
        a_broker_task().with_broker(
            a_broker()
                .without_messages()
                .without_clients()
                .with_connected_client(another_client_id())
                .with_subscription(another_client_id(), a_topic_id()),
        ),
    );

    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;

    assert!(matches!(reports.as_slice(), [report]
        if report.disconnected_client_ids == [a_client_id()]
            && report.queued_client_ids == [another_client_id()]
            && report.full_client_ids.is_empty()));
}

#[tokio::test]
async fn a_publication_without_subscribers_still_returns_its_dispatch_report() {
    let broker = start_broker(
        a_broker_task().with_broker(a_broker().without_messages().without_subscriptions()),
    );

    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;

    assert!(matches!(reports.as_slice(), [report]
        if report.message.topic_id() == a_topic_id() && report.message.payload() == a_payload()
            && report.queued_client_ids.is_empty() && report.full_client_ids.is_empty()
            && report.disconnected_client_ids.is_empty()));
}

#[tokio::test]
async fn the_publication_report_shares_the_message_queued_for_delivery() {
    let broker = start_broker(a_broker_task().without_messages());

    let reports = broker.request(publish(a_payload())).await.unwrap();
    let received = broker
        .request(TakeNextMessageForClient {
            client_id: a_client_id(),
        })
        .await
        .unwrap()
        .unwrap();
    broker.stop().await;

    assert!(matches!(reports.as_slice(), [report] if Arc::ptr_eq(&report.message, &received)));
}

#[tokio::test]
async fn a_rejected_publication_returns_its_message_without_draining_a_full_topic() {
    let broker = start_broker(
        a_broker_task()
            .with_broker(a_broker().with_topic_capacity(a_topic_id(), capacity_for_one_message())),
    );

    let rejected = broker.request(publish(a_payload())).await;
    let mut stopped = broker.stop().await;
    let remaining = [
        stopped.dispatch_next_topic_message(a_topic_id()).unwrap(),
        stopped.dispatch_next_topic_message(a_topic_id()).unwrap(),
    ]
    .map(|report| report.map(|report| report.message.payload().to_vec()));

    assert!(
        matches!(rejected, Err(PublishError::TopicQueueFull(message))
        if message.topic_id() == a_topic_id() && message.payload() == a_payload())
    );
    assert_eq!(remaining, [Some(another_payload().to_vec()), None]);
}

#[tokio::test]
async fn a_rejected_publication_leaves_the_subscribers_existing_mailbox_unchanged() {
    let broker = start_broker(
        a_broker_task()
            .with_broker(a_broker().with_topic_capacity(a_topic_id(), capacity_for_one_message())),
    );

    let _rejected = broker.request(publish(a_payload())).await;
    let mut stopped = broker.stop().await;
    let deliveries =
        take_delivery_payloads(&mut stopped, a_client_id(), capacity_for_one_message() + 1)
            .unwrap();

    assert_eq!(deliveries, [Some(a_payload().to_vec()), None]);
}
