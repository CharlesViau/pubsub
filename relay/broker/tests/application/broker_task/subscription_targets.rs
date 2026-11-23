use crate::fixtures::broker_task::commands::{connect, disconnect, publish};
use crate::fixtures::broker_task::support::{a_broker_task, admit, complete, start_broker};
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::a_payload;
use crate::fixtures::subscription_targets::{
    SERVICE, a_subscription_broker, subscribe_client, unsubscribe_client,
};
use crate::fixtures::topic::a_topic_id;
use broker::commands::Disconnect;
use broker::domain::subscription_error::SubscriptionError;

#[tokio::test]
async fn a_service_assigned_subscription_receives_the_next_publication() {
    let broker = start_broker(a_broker_task().with_broker(a_subscription_broker()));

    let subscribed = broker.request(subscribe_client()).await;
    let reports = broker.request(publish(a_payload())).await.unwrap();
    broker.stop().await;

    assert_eq!(
        (subscribed, reports[0].queued_client_ids.as_slice()),
        (Ok(true), [a_client_id()].as_slice())
    );
}

#[tokio::test]
async fn disconnecting_the_target_before_subscription_prevents_a_future_subscription() {
    let (handle, task) = a_broker_task().with_broker(a_subscription_broker()).build();
    let disconnected = admit(&handle, disconnect());
    let subscribed = admit(&handle, subscribe_client());
    let reconnected = admit(&handle, connect());
    let published = admit(&handle, publish(a_payload()));

    drop(handle);
    task.run().await;
    complete(disconnected).await;
    let result = complete(subscribed).await;
    complete(reconnected).await;
    let reports = complete(published).await.unwrap();

    assert_eq!(
        (result, reports[0].queued_client_ids.is_empty()),
        (
            Err(SubscriptionError::ClientNotConnected(a_client_id())),
            true
        )
    );
}

#[tokio::test]
async fn disconnecting_the_target_before_unsubscription_rejects_the_request() {
    let (handle, task) = a_broker_task()
        .with_broker(a_subscription_broker().with_subscription(a_client_id(), a_topic_id()))
        .build();
    let disconnected = admit(&handle, disconnect());
    let unsubscribed = admit(&handle, unsubscribe_client());

    drop(handle);
    task.run().await;
    complete(disconnected).await;
    let result = complete(unsubscribed).await;

    assert_eq!(
        result,
        Err(SubscriptionError::ClientNotConnected(a_client_id()))
    );
}

#[tokio::test]
async fn a_service_disconnected_before_execution_cannot_change_subscriptions() {
    let (handle, task) = a_broker_task()
        .with_broker(a_subscription_broker().with_subscription(a_client_id(), a_topic_id()))
        .build();
    let disconnected = admit(&handle, Disconnect { client_id: SERVICE });
    let subscribed = admit(&handle, subscribe_client());
    let unsubscribed = admit(&handle, unsubscribe_client());
    let published = admit(&handle, publish(a_payload()));

    drop(handle);
    task.run().await;
    complete(disconnected).await;
    let results = [complete(subscribed).await, complete(unsubscribed).await];
    let reports = complete(published).await.unwrap();

    assert_eq!(
        (results, reports[0].queued_client_ids.as_slice()),
        (
            [Err(SubscriptionError::ClientNotConnected(SERVICE)); 2],
            [a_client_id()].as_slice()
        )
    );
}

#[tokio::test]
async fn dropping_an_admitted_subscription_reply_keeps_the_new_recipient() {
    let (handle, task) = a_broker_task().with_broker(a_subscription_broker()).build();
    let abandoned = admit(&handle, subscribe_client());
    let published = admit(&handle, publish(a_payload()));

    drop(abandoned);
    drop(handle);
    task.run().await;
    let reports = complete(published).await.unwrap();

    assert_eq!(reports[0].queued_client_ids, [a_client_id()]);
}

#[tokio::test]
async fn dropping_an_admitted_unsubscription_reply_removes_the_recipient() {
    let (handle, task) = a_broker_task()
        .with_broker(a_subscription_broker().with_subscription(a_client_id(), a_topic_id()))
        .build();
    let abandoned = admit(&handle, unsubscribe_client());
    let published = admit(&handle, publish(a_payload()));

    drop(abandoned);
    drop(handle);
    task.run().await;
    let reports = complete(published).await.unwrap();

    assert!(reports[0].queued_client_ids.is_empty());
}
