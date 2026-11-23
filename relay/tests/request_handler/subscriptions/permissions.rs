use crate::fixtures::request_handler::subscriptions::*;
use crate::fixtures::request_handler::{another_request_id, decode_frame};
use broker::ClientRole;
use protocol::{Frame, Packet, SubscriptionRejection};

#[tokio::test]
async fn a_player_subscription_request_returns_a_correlated_rejection() {
    let exchange = a_subscription_exchange()
        .with_role(ClientRole::Player)
        .without_subscriptions()
        .build();
    let input = a_subscribe_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    exchange.stop().await;

    assert_eq!(
        decode_frame(&output).frame,
        Frame {
            request_id: another_request_id(),
            packet: Packet::SubscribeRejected(SubscriptionRejection::Unauthorized),
        }
    );
}

#[tokio::test]
async fn a_player_unsubscription_request_returns_a_correlated_rejection() {
    let exchange = a_subscription_exchange()
        .with_role(ClientRole::Player)
        .build();
    let input = an_unsubscribe_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    exchange.stop().await;

    assert_eq!(
        decode_frame(&output).frame,
        Frame {
            request_id: another_request_id(),
            packet: Packet::UnsubscribeRejected(SubscriptionRejection::Unauthorized),
        }
    );
}

#[tokio::test]
async fn a_disconnected_client_subscription_request_returns_a_correlated_rejection() {
    let exchange = a_subscription_exchange().without_clients().build();
    let input = a_subscribe_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    exchange.stop().await;

    assert_eq!(
        decode_frame(&output).frame,
        Frame {
            request_id: another_request_id(),
            packet: Packet::SubscribeRejected(SubscriptionRejection::ClientNotConnected),
        }
    );
}

#[tokio::test]
async fn a_disconnected_client_unsubscription_request_returns_a_correlated_rejection() {
    let exchange = a_subscription_exchange().without_clients().build();
    let input = an_unsubscribe_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    exchange.stop().await;

    assert_eq!(
        decode_frame(&output).frame,
        Frame {
            request_id: another_request_id(),
            packet: Packet::UnsubscribeRejected(SubscriptionRejection::ClientNotConnected),
        }
    );
}
