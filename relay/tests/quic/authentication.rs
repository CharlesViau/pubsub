use crate::fixtures::authentication::{
    ACCESS_TOKEN, INVALID_ACCESS_TOKEN, PendingAuthenticationGateway,
    ShortLivedAuthenticationGateway, TestAuthenticationGateway, UnansweredRefreshGateway,
    an_authentication_request,
};
use crate::fixtures::client::a_client_id;
use crate::fixtures::quic::{a_quic_exchange, short_request_timeouts};
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;
use crate::fixtures::request_handler::{a_publish_request, decode_frame};
use authentication::AuthenticationError;
use broker::ClientNotConnected;
use protocol::{AuthenticationRejection, Packet};
use std::sync::Arc;

#[tokio::test]
async fn an_unconfigured_gateway_does_not_grant_service_permissions_to_an_anonymous_player() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .without_authentication()
        .build()
        .await;

    let reply = exchange.peer.request(&a_subscribe_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::AuthenticationRejected(AuthenticationRejection::Required)
    );
}

#[tokio::test]
async fn an_unconfigured_gateway_rejects_player_authentication_as_unavailable() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .without_authentication()
        .build()
        .await;

    let reply = exchange
        .peer
        .request(&an_authentication_request(ACCESS_TOKEN))
        .await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::AuthenticationRejected(AuthenticationRejection::Unavailable)
    );
}

#[tokio::test]
async fn an_authenticated_player_cannot_publish_without_a_service_grant() {
    let mut exchange = a_quic_exchange().with_player_connection().build().await;

    let reply = exchange.peer.request(&a_publish_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::PublishRejected(protocol::PublishRejection::Unauthorized)
    );
}

#[tokio::test]
async fn a_player_cannot_publish_before_authenticating() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .build()
        .await;

    let reply = exchange.peer.request(&a_publish_request().build()).await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::AuthenticationRejected(AuthenticationRejection::Required)
    );
}

#[tokio::test]
async fn an_invalid_player_token_is_rejected() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .build()
        .await;

    let reply = exchange
        .peer
        .request(&an_authentication_request(INVALID_ACCESS_TOKEN))
        .await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::AuthenticationRejected(AuthenticationRejection::InvalidCredentials)
    );
}

#[tokio::test]
async fn a_gateway_outage_does_not_admit_an_unauthenticated_player() {
    let gateway = TestAuthenticationGateway {
        result: Err(AuthenticationError::Unavailable),
    };
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .with_authentication(Arc::new(gateway))
        .build()
        .await;

    let reply = exchange
        .peer
        .request(&an_authentication_request(ACCESS_TOKEN))
        .await;
    exchange.shutdown().await;

    assert_eq!(
        decode_frame(&reply).frame.packet,
        Packet::AuthenticationRejected(AuthenticationRejection::Unavailable)
    );
}

#[tokio::test]
async fn a_peer_disconnect_cancels_pending_authentication() {
    let gateway = Arc::new(PendingAuthenticationGateway::default());
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .with_authentication(gateway.clone())
        .build()
        .await;
    exchange
        .peer
        .send_fragment(&an_authentication_request(ACCESS_TOKEN))
        .await;
    gateway.wait_until_started().await;

    exchange.peer.disconnect();

    gateway.wait_until_cancelled().await;
    exchange.shutdown().await;
}

#[tokio::test]
async fn server_shutdown_cancels_pending_authentication() {
    let gateway = Arc::new(PendingAuthenticationGateway::default());
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .with_authentication(gateway.clone())
        .build()
        .await;
    exchange
        .peer
        .send_fragment(&an_authentication_request(ACCESS_TOKEN))
        .await;
    gateway.wait_until_started().await;

    exchange.shutdown().await;

    gateway.wait_until_cancelled().await;
}

#[tokio::test]
async fn a_peer_disconnect_cancels_a_pending_token_refresh() {
    let gateway = Arc::new(UnansweredRefreshGateway::default());
    let mut exchange = a_quic_exchange()
        .with_player_connection()
        .with_authentication(gateway.clone())
        .build()
        .await;
    exchange
        .peer
        .send_fragment(&an_authentication_request(ACCESS_TOKEN))
        .await;
    gateway.wait_until_the_refresh_started().await;

    exchange.peer.disconnect();

    gateway.wait_until_the_refresh_was_cancelled().await;
    exchange.shutdown().await;
}

#[tokio::test]
async fn server_shutdown_does_not_wait_for_a_pending_token_refresh() {
    let gateway = Arc::new(UnansweredRefreshGateway::default());
    let mut exchange = a_quic_exchange()
        .with_player_connection()
        .with_authentication(gateway.clone())
        .build()
        .await;
    exchange
        .peer
        .send_fragment(&an_authentication_request(ACCESS_TOKEN))
        .await;
    gateway.wait_until_the_refresh_started().await;

    exchange.shutdown().await;

    gateway.wait_until_the_refresh_was_cancelled().await;
}

#[tokio::test]
async fn a_player_session_closes_when_its_authentication_expires() {
    let exchange = a_quic_exchange()
        .with_player_connection()
        .with_authentication(Arc::new(ShortLivedAuthenticationGateway))
        .build()
        .await;

    let closed = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(
        matches!(closed, communication::quic::ConnectionError::ApplicationClosed(reason)
        if reason.error_code == protocol::AUTHENTICATION_EXPIRED_CODE.into())
    );
}

#[tokio::test]
async fn authentication_expiring_during_confirmation_closes_with_its_expiry_reason() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .with_authentication(Arc::new(ShortLivedAuthenticationGateway))
        .without_response_credit()
        .build()
        .await;

    exchange
        .peer
        .send_fragment(&an_authentication_request(ACCESS_TOKEN))
        .await;
    let closed = exchange.peer.closed().await;
    let mut stopped = exchange.shutdown().await;
    let delivery = stopped.take_next_message_for_client(a_client_id());

    assert!(matches!(
        (closed, delivery),
        (communication::quic::ConnectionError::ApplicationClosed(reason), Err(ClientNotConnected(client_id)))
        if reason.error_code == protocol::AUTHENTICATION_EXPIRED_CODE.into()
            && client_id == a_client_id()
    ));
}

#[tokio::test]
async fn an_authentication_reply_cannot_hold_a_connection_past_its_deadline() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .without_response_credit()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;

    exchange
        .peer
        .send_fragment(&an_authentication_request(ACCESS_TOKEN))
        .await;
    let closed = exchange.peer.closed().await;
    let mut stopped = exchange.shutdown().await;
    let delivery = stopped.take_next_message_for_client(a_client_id());

    assert!(matches!(
        (closed, delivery),
        (communication::quic::ConnectionError::ApplicationClosed(reason), Err(ClientNotConnected(client_id)))
        if reason.error_code != protocol::AUTHENTICATION_EXPIRED_CODE.into()
            && client_id == a_client_id()
    ));
}

#[tokio::test]
async fn a_rejected_authentication_reply_is_also_bounded_by_its_deadline() {
    let mut exchange = a_quic_exchange()
        .with_unauthenticated_player()
        .without_response_credit()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;

    exchange
        .peer
        .send_fragment(&an_authentication_request(INVALID_ACCESS_TOKEN))
        .await;
    let closed = exchange.peer.closed().await;
    exchange.shutdown().await;

    assert!(matches!(
        closed,
        communication::quic::ConnectionError::ApplicationClosed(_)
    ));
}
