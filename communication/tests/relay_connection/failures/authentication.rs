use crate::fixtures::scripted_server::{
    ACCESS_TOKEN, FIRST_REQUEST_ID, REQUEST_TIMEOUT, a_reply, a_scripted_server,
    wrong_request_identifier_error,
};
use crate::fixtures::{a_client_id, a_topic_id, within_timeout};
use communication::quic::{ConnectionError, ReadError, ReadFrameError, WriteError};
use communication::{ConnectError, MessageError, ReceiveError, RelayConnection, RequestError};
use protocol::{AuthenticationRejection, Packet};

#[tokio::test]
async fn connecting_sends_the_configured_access_token() {
    let server = a_scripted_server().build();

    let (connected, _, received) = server
        .authenticate(a_reply().with_packet(Packet::AuthenticationAccepted(a_client_id())))
        .await;
    connected.unwrap().close().await.unwrap();
    server.shutdown().await;

    assert_eq!(received, ACCESS_TOKEN);
}

#[tokio::test]
async fn an_authenticated_connection_can_issue_the_next_request() {
    let server = a_scripted_server().build();
    let (connected, mut peer, _) = server
        .authenticate(a_reply().with_packet(Packet::AuthenticationAccepted(a_client_id())))
        .await;
    let mut client = connected.unwrap();

    let (subscribed, _) = within_timeout(async {
        tokio::join!(client.subscribe(a_topic_id()), peer.respond(a_reply()))
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(subscribed.is_ok());
}

#[tokio::test]
async fn rejected_credentials_report_the_server_reason_and_close_the_connection() {
    let server = a_scripted_server().build();

    let (connected, peer, _) = server
        .authenticate(a_reply().with_packet(Packet::AuthenticationRejected(
            AuthenticationRejection::InvalidCredentials,
        )))
        .await;
    let closed = peer.closed().await;
    server.shutdown().await;

    assert!(matches!(
        connected,
        Err(ConnectError::Authentication(
            RequestError::AuthenticationRejected(AuthenticationRejection::InvalidCredentials)
        ))
    ));
    assert!(matches!(closed, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn authentication_replies_must_match_the_request_identifier() {
    let server = a_scripted_server().build();

    let (connected, _, _) = server
        .authenticate(
            a_reply()
                .with_packet(Packet::AuthenticationAccepted(a_client_id()))
                .with_wrong_request_id(),
        )
        .await;
    server.shutdown().await;

    assert!(matches!(
        connected,
        Err(ConnectError::Authentication(RequestError::Protocol(error)))
            if error == wrong_request_identifier_error(FIRST_REQUEST_ID)
    ));
}

#[tokio::test]
async fn authentication_exposes_the_broker_assigned_client_identifier() {
    let server = a_scripted_server().build();

    let (connected, _, _) = server
        .authenticate(a_reply().with_packet(Packet::AuthenticationAccepted(a_client_id())))
        .await;
    let client = connected.unwrap();
    let client_id = client.client_id();
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(client_id, Some(a_client_id()));
}

#[tokio::test]
async fn a_connection_without_authentication_has_no_broker_assigned_identifier() {
    let server = a_scripted_server().build();

    let (client, _) = server.connect().await;
    let client_id = client.client_id();
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(client_id, None);
}

#[tokio::test]
async fn a_subscription_reply_cannot_complete_authentication() {
    let server = a_scripted_server().build();

    let (connected, _, _) = server.authenticate(a_reply()).await;
    server.shutdown().await;

    assert!(matches!(
        connected,
        Err(ConnectError::Authentication(RequestError::Protocol(error)))
            if error == MessageError::from(protocol::ProtocolError::UnexpectedPacket)
    ));
}

#[tokio::test]
async fn authentication_has_a_bounded_reply_deadline() {
    let server = a_scripted_server()
        .with_request_timeout(REQUEST_TIMEOUT)
        .build();
    let config = server.client_config().with_access_token(ACCESS_TOKEN);

    let (connected, _) = within_timeout(async {
        tokio::join!(RelayConnection::connect(config), async {
            let mut peer = server.accept().await;
            peer.request_id().await;
            peer.closed().await
        })
    })
    .await;
    server.shutdown().await;

    assert!(matches!(
        connected,
        Err(ConnectError::Authentication(RequestError::TimedOut))
    ));
}

#[tokio::test]
async fn an_expired_session_is_reported_while_receiving() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;

    peer.close_with_code(protocol::AUTHENTICATION_EXPIRED_CODE);
    let received = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(received, Err(ReceiveError::AuthenticationExpired)));
}

#[tokio::test]
async fn an_expired_session_is_reported_while_waiting_for_a_reply() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(client.subscribe(a_topic_id()), async {
            peer.request_id().await;
            peer.close_with_code(protocol::AUTHENTICATION_EXPIRED_CODE);
        })
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(result, Err(RequestError::AuthenticationExpired)));
}

#[tokio::test]
async fn an_expired_session_is_reported_from_a_write_failure() {
    let server = a_scripted_server().build();
    let closed = server
        .remote_close_error(protocol::AUTHENTICATION_EXPIRED_CODE)
        .await;

    let result = RequestError::from(WriteError::ConnectionLost(closed));
    server.shutdown().await;

    assert!(matches!(result, RequestError::AuthenticationExpired));
}

#[tokio::test]
async fn an_expired_session_is_reported_from_a_delivery_read_failure() {
    let server = a_scripted_server().build();
    let closed = server
        .remote_close_error(protocol::AUTHENTICATION_EXPIRED_CODE)
        .await;

    let result = ReceiveError::from(ReadFrameError::Read(ReadError::ConnectionLost(closed)));
    server.shutdown().await;

    assert!(matches!(result, ReceiveError::AuthenticationExpired));
}

#[tokio::test]
async fn an_incomplete_authentication_reply_at_stream_end_is_rejected() {
    let server = a_scripted_server().build();

    let (connected, _, _) = server
        .authenticate(
            a_reply()
                .with_packet(Packet::AuthenticationAccepted(a_client_id()))
                .truncated(),
        )
        .await;
    server.shutdown().await;

    assert!(matches!(
        connected,
        Err(ConnectError::Authentication(RequestError::Read(
            ReadFrameError::Truncated { .. }
        )))
    ));
}
