use crate::fixtures::targeted_subscriptions::*;
use crate::fixtures::*;
use protocol::SubscriptionRejection::{ClientNotConnected, TopicNotRegistered, Unauthorized};

#[tokio::test]
async fn a_service_subscribes_an_authenticated_player_to_deliveries() {
    let mut exchange = a_targeted_subscription_exchange().build().await;

    exchange.subscribe_player(a_topic_id()).await.unwrap();
    exchange.publish(a_topic_id(), a_payload()).await;
    let received = exchange.receive_player_delivery().await;
    exchange.close().await;

    assert_eq!(received, (a_topic_id(), a_payload().to_vec()));
}

#[tokio::test]
async fn removing_a_targeted_subscription_stops_later_deliveries_for_that_topic() {
    let mut exchange = a_targeted_subscription_exchange()
        .with_subscription(a_topic_id())
        .with_subscription(another_topic_id())
        .build()
        .await;

    exchange.unsubscribe_player(a_topic_id()).await.unwrap();
    exchange.publish(a_topic_id(), a_payload()).await;
    exchange
        .publish(another_topic_id(), another_payload())
        .await;
    let received = exchange.receive_player_delivery().await;
    exchange.close().await;

    assert_eq!(received, (another_topic_id(), another_payload().to_vec()));
}

#[tokio::test]
async fn removing_a_targeted_subscription_keeps_earlier_distributed_deliveries() {
    let mut exchange = a_targeted_subscription_exchange()
        .with_subscription(a_topic_id())
        .build()
        .await;
    exchange.service.subscribe(a_topic_id()).await.unwrap();
    exchange.publish(a_topic_id(), a_payload()).await;
    within_timeout(exchange.service.receive()).await.unwrap();

    exchange.unsubscribe_player(a_topic_id()).await.unwrap();
    let received = exchange.receive_player_delivery().await;
    exchange.close().await;

    assert_eq!(received, (a_topic_id(), a_payload().to_vec()));
}

#[tokio::test]
async fn a_player_cannot_change_another_clients_targeted_subscription() {
    let mut exchange = a_targeted_subscription_exchange()
        .with_subscription(a_topic_id())
        .build()
        .await;
    let mut requester = exchange.another_player().await;

    let subscribe = requester
        .subscribe_client(exchange.player_id, another_topic_id())
        .await;
    let unsubscribe = requester
        .unsubscribe_client(exchange.player_id, a_topic_id())
        .await;
    exchange
        .publish(another_topic_id(), another_payload())
        .await;
    exchange.publish(a_topic_id(), a_payload()).await;
    let received = exchange.receive_player_delivery().await;
    requester.close().await.unwrap();
    exchange.close().await;

    assert_eq!(
        (
            subscription_outcome(subscribe),
            subscription_outcome(unsubscribe),
            received
        ),
        (
            Err(Unauthorized),
            Err(Unauthorized),
            (a_topic_id(), a_payload().to_vec())
        )
    );
}

#[tokio::test]
async fn a_player_cannot_subscribe_itself_through_the_targeted_operation() {
    let mut exchange = a_targeted_subscription_exchange().build().await;

    let result = exchange
        .player
        .subscribe_client(exchange.player_id, a_topic_id())
        .await;
    exchange.close().await;

    assert_eq!(subscription_outcome(result), Err(Unauthorized));
}

#[tokio::test]
async fn a_missing_target_is_rejected_without_breaking_the_service_connection() {
    let mut exchange = a_targeted_subscription_exchange().build().await;

    let subscribe = exchange
        .service
        .subscribe_client(missing_client_id(), a_topic_id())
        .await;
    let unsubscribe = exchange
        .service
        .unsubscribe_client(missing_client_id(), a_topic_id())
        .await;
    exchange.subscribe_player(a_topic_id()).await.unwrap();
    exchange.publish(a_topic_id(), a_payload()).await;
    let received = exchange.receive_player_delivery().await;
    exchange.close().await;

    assert_eq!(
        (
            subscription_outcome(subscribe),
            subscription_outcome(unsubscribe),
            received
        ),
        (
            Err(ClientNotConnected),
            Err(ClientNotConnected),
            (a_topic_id(), a_payload().to_vec())
        )
    );
}

#[tokio::test]
async fn an_unregistered_target_topic_is_rejected_without_breaking_the_connection() {
    let mut exchange = a_targeted_subscription_exchange().build().await;

    let subscribe = exchange.subscribe_player(an_unregistered_topic_id()).await;
    let unsubscribe = exchange
        .unsubscribe_player(an_unregistered_topic_id())
        .await;
    exchange.subscribe_player(a_topic_id()).await.unwrap();
    exchange.publish(a_topic_id(), a_payload()).await;
    let received = exchange.receive_player_delivery().await;
    exchange.close().await;

    assert_eq!(
        (
            subscription_outcome(subscribe),
            subscription_outcome(unsubscribe),
            received
        ),
        (
            Err(TopicNotRegistered),
            Err(TopicNotRegistered),
            (a_topic_id(), a_payload().to_vec())
        )
    );
}
