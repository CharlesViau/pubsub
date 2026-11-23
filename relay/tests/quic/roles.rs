use crate::fixtures::authentication::TestAuthenticationGateway;
use crate::fixtures::quic::a_quic_exchange;
use crate::fixtures::request_handler::decode_frame;
use crate::fixtures::request_handler::subscriptions::{
    a_subscribe_request, an_unsubscribe_request,
};
use authentication::AuthenticationError;
use protocol::{Packet, SubscriptionRejection};
use std::sync::Arc;

#[tokio::test]
async fn a_verified_service_keeps_its_permissions_when_player_authentication_is_unavailable() {
    let gateway = TestAuthenticationGateway {
        result: Err(AuthenticationError::Unavailable),
    };
    let mut exchange = a_quic_exchange()
        .with_authentication(Arc::new(gateway))
        .build()
        .await;

    let reply = exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(decode_frame(&reply).frame.packet, Packet::SubscribeAccepted);
}

#[tokio::test]
async fn a_player_cannot_subscribe_itself() {
    let mut exchange = a_quic_exchange().with_player_connection().build().await;

    let reply = exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::SubscribeRejected(SubscriptionRejection::Unauthorized)
    );
}

#[tokio::test]
async fn a_player_cannot_unsubscribe_itself() {
    let mut exchange = a_quic_exchange().with_player_connection().build().await;

    let reply = exchange
        .peer
        .request(&an_unsubscribe_request().build())
        .await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::UnsubscribeRejected(SubscriptionRejection::Unauthorized)
    );
}

#[tokio::test]
async fn a_verified_service_can_subscribe_itself() {
    let mut exchange = a_quic_exchange().build().await;

    let reply = exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(decode_frame(&reply).frame.packet, Packet::SubscribeAccepted);
}
