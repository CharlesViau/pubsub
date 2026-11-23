use crate::fixtures::broker::{a_broker, a_service_broker};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::commands::connect;
use crate::fixtures::broker_task::support::start_broker;
use crate::fixtures::client::a_client_id;
use crate::fixtures::topic::a_topic_id;
use broker::commands::{Connect, RequestSubscribe, RequestUnsubscribe};
use broker::domain::client::ClientRole;
use broker::domain::subscription_error::SubscriptionError;

#[tokio::test]
async fn a_player_subscription_request_is_rejected() {
    let broker = start_broker(a_broker_task());

    let result = broker
        .request(RequestSubscribe {
            client_id: a_client_id(),
            topic_id: a_topic_id(),
        })
        .await;
    broker.stop().await;

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[tokio::test]
async fn a_player_unsubscription_request_is_rejected() {
    let broker = start_broker(a_broker_task());

    let result = broker
        .request(RequestUnsubscribe {
            client_id: a_client_id(),
            topic_id: a_topic_id(),
        })
        .await;
    broker.stop().await;

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[tokio::test]
async fn a_service_unsubscription_request_is_accepted() {
    let broker = start_broker(a_broker_task().with_broker(a_service_broker()));

    let result = broker
        .request(RequestUnsubscribe {
            client_id: a_client_id(),
            topic_id: a_topic_id(),
        })
        .await;
    broker.stop().await;

    assert_eq!(result, Ok(true));
}

#[tokio::test]
async fn a_service_connected_by_the_application_can_request_subscriptions() {
    let broker = start_broker(
        a_broker_task().with_broker(
            a_broker()
                .without_clients()
                .without_subscriptions()
                .without_messages(),
        ),
    );
    broker
        .request(Connect {
            role: ClientRole::Service,
            ..connect()
        })
        .await;

    let result = broker
        .request(RequestSubscribe {
            client_id: a_client_id(),
            topic_id: a_topic_id(),
        })
        .await;
    broker.stop().await;

    assert_eq!(result, Ok(true));
}
