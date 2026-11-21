use crate::fixtures::broker::a_broker;
use crate::fixtures::broker_task::an_empty_broker_task;
use crate::fixtures::broker_task::commands::*;
use crate::fixtures::broker_task::support::*;
use crate::fixtures::topic::capacity_for_one_message;
use broker::application::broker_task::Publish;
use broker::domain::client_registry::ClientNotConnected;
use broker::domain::topic_registry::error::{PublishError, TopicLookupError};
use std::sync::Arc;

#[tokio::test]
async fn registering_a_topic_allows_publications() {
    let broker = start_broker(an_empty_broker_task());

    broker
        .request(register_topic(capacity_for_one_message()))
        .await;
    let publication = broker.request(publish(a_payload())).await;
    broker.stop().await;

    assert!(publication.is_ok());
}

#[tokio::test]
async fn connecting_a_client_creates_an_empty_mailbox() {
    let broker = start_broker(an_empty_broker_task());

    broker.request(connect()).await;
    let message = broker.request(take_message()).await;
    broker.stop().await;

    assert!(matches!(message, Ok(None)));
}

#[tokio::test]
async fn subscribing_reports_a_new_subscription() {
    let broker = start_broker(a_broker_task().with_broker(a_broker().without_subscriptions()));

    let subscribed = broker.request(subscribe()).await;
    broker.stop().await;

    assert_eq!(subscribed, Ok(true));
}

#[tokio::test]
async fn subscribing_adds_the_client_to_publication_recipients() {
    let broker = start_broker(
        a_broker_task().with_broker(
            a_broker()
                .without_messages()
                .without_clients()
                .without_subscriptions(),
        ),
    );

    broker.request(subscribe()).await.unwrap();
    broker.request(connect()).await;
    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;

    assert!(matches!(
        reports.as_slice(),
        [report] if report.queued_client_ids == [a_client_id()]
    ));
}

#[tokio::test]
async fn dispatch_reports_the_subscriber_as_a_recipient() {
    let broker = start_broker(a_broker_task());

    let report = broker.request(dispatch_next()).await.unwrap().unwrap();
    broker.stop().await;

    assert_eq!(report.queued_client_ids, vec![a_client_id()]);
}

#[tokio::test]
async fn the_subscriber_receives_the_published_payload() {
    let broker = start_broker(a_broker_task());

    let received = broker.request(take_message()).await.unwrap().unwrap();
    broker.stop().await;

    assert_eq!(received.payload, a_payload());
}

#[tokio::test]
async fn dispatch_and_mailbox_share_the_same_message() {
    let broker = start_broker(a_broker_task().without_dispatched_messages());

    let report = broker.request(dispatch_next()).await.unwrap().unwrap();
    let received = broker.request(take_message()).await.unwrap().unwrap();
    broker.stop().await;

    assert!(Arc::ptr_eq(&report.message, &received));
}

#[tokio::test]
async fn dispatch_consumes_the_pending_publication() {
    let broker = start_broker(a_broker_task());

    broker.request(dispatch_next()).await.unwrap();
    let next_dispatch = broker.request(dispatch_next()).await;
    broker.stop().await;

    assert!(matches!(next_dispatch, Ok(None)));
}

#[tokio::test]
async fn taking_a_message_consumes_the_mailbox_entry() {
    let broker = start_broker(a_broker_task());

    broker.request(take_message()).await.unwrap();
    let next_message = broker.request(take_message()).await;
    broker.stop().await;

    assert!(matches!(next_message, Ok(None)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_publishers_receive_successful_replies() {
    let broker = start_broker(a_broker_task().without_messages());

    let first = broker.spawn_request(publish(a_payload()));
    let second = broker.spawn_request(publish(another_payload()));
    let replies = [complete(first).await, complete(second).await];
    broker.stop().await;

    assert!(replies.iter().all(Result::is_ok));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_publishers_deliver_each_publication_once() {
    let broker = start_broker(a_broker_task().without_messages());
    let mut expected = [a_payload().to_vec(), another_payload().to_vec()];
    expected.sort();

    let first = broker.spawn_request(publish(a_payload()));
    let second = broker.spawn_request(publish(another_payload()));
    let _replies = [complete(first).await, complete(second).await];
    let mut broker = broker.stop().await;
    let mut payloads = [next_delivery(&mut broker), next_delivery(&mut broker)]
        .map(|message| message.payload.clone());
    payloads.sort();
    let remaining_publication = broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let remaining_delivery = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(payloads, expected);
    assert!(remaining_publication.is_none());
    assert!(remaining_delivery.is_none());
}

#[tokio::test]
async fn an_unknown_topic_returns_the_rejected_message() {
    let broker = start_broker(an_empty_broker_task());

    let publication = broker.request(publish(a_payload())).await;
    broker.stop().await;

    assert!(matches!(
        publication,
        Err(PublishError::TopicNotRegistered(message))
            if message.topic_id == a_topic_id() && message.payload == a_payload()
    ));
}

#[tokio::test]
async fn a_rejected_message_can_be_published_after_topic_registration() {
    let broker = start_broker(an_empty_broker_task());
    let Err(PublishError::TopicNotRegistered(message)) = broker.request(publish(a_payload())).await
    else {
        panic!("the fixture has no registered topic");
    };

    broker
        .request(register_topic(capacity_for_one_message()))
        .await;
    let publication = broker.request(Publish { message }).await;
    broker.stop().await;

    assert!(publication.is_ok());
}

#[tokio::test]
async fn subscribing_to_an_unknown_topic_returns_the_topic_error() {
    let broker = start_broker(an_empty_broker_task());

    let subscription = broker.request(subscribe()).await;
    broker.stop().await;

    assert_eq!(
        subscription,
        Err(TopicLookupError::TopicNotRegistered(a_topic_id()))
    );
}

#[tokio::test]
async fn reading_an_unconnected_client_returns_the_client_error() {
    let broker = start_broker(an_empty_broker_task());

    let message = broker.request(take_message()).await;
    broker.stop().await;

    assert!(matches!(message, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[tokio::test]
async fn a_full_topic_returns_the_rejected_message() {
    let broker = start_broker(
        a_broker_task()
            .with_broker(a_broker().with_topic_capacity(a_topic_id(), capacity_for_one_message())),
    );

    let publication = broker.request(publish(a_payload())).await;
    broker.stop().await;

    assert!(matches!(
        publication,
        Err(PublishError::TopicQueueFull(message))
            if message.topic_id == a_topic_id() && message.payload == a_payload()
    ));
}

#[tokio::test]
async fn unsubscribing_reports_a_removed_subscription() {
    let broker = start_broker(a_broker_task());

    let unsubscribed = broker.request(unsubscribe()).await;
    broker.stop().await;

    assert_eq!(unsubscribed, Ok(true));
}

#[tokio::test]
async fn unsubscribing_prevents_later_delivery() {
    let broker = start_broker(a_broker_task().without_messages());

    broker.request(unsubscribe()).await.unwrap();
    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;

    assert!(matches!(reports.as_slice(), [report] if report.queued_client_ids.is_empty()));
}

#[tokio::test]
async fn disconnecting_removes_the_client() {
    let broker = start_broker(a_broker_task());

    broker.request(disconnect()).await;
    let message = broker.request(take_message()).await;
    broker.stop().await;

    assert!(matches!(message, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[tokio::test]
async fn disconnected_subscriptions_are_not_restored_on_reconnection() {
    let broker = start_broker(a_broker_task().without_messages());

    broker.request(disconnect()).await;
    broker.request(connect()).await;
    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;

    assert!(matches!(reports.as_slice(), [report] if report.queued_client_ids.is_empty()));
}
