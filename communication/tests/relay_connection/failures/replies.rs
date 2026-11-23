use crate::fixtures::scripted_server::{
    a_reply, a_scripted_server, unsupported_version_error, wrong_request_identifier_error,
};
use crate::fixtures::{a_topic_id, within_timeout};
use communication::quic::{ConnectionError, ReadFrameError};
use communication::{MessageError, RequestError};
use protocol::{AuthenticationRejection, Packet};

#[tokio::test]
async fn a_request_reports_that_authentication_is_required() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::AuthenticationRejected(
                AuthenticationRejection::Required
            )))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::AuthenticationRejected(
            AuthenticationRejection::Required
        ))
    ));
}

#[tokio::test]
async fn an_authentication_requirement_must_match_the_request_identifier() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request_id) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(
                a_reply()
                    .with_packet(Packet::AuthenticationRejected(
                        AuthenticationRejection::Required
                    ))
                    .with_wrong_request_id()
            )
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == wrong_request_identifier_error(request_id)
    ));
}

#[tokio::test]
async fn an_explicit_overload_rejection_keeps_the_connection_usable() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (rejected, _) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::SubscribeRejected(
                protocol::SubscriptionRejection::BrokerBusy
            )))
        )
    })
    .await;
    let (accepted, _) = within_timeout(async {
        tokio::join!(client.subscribe(a_topic_id()), peer.respond(a_reply()))
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        rejected,
        Err(RequestError::SubscriptionRejected(
            protocol::SubscriptionRejection::BrokerBusy
        ))
    ));
    assert!(accepted.is_ok());
}

#[tokio::test]
async fn a_reply_with_another_request_id_is_rejected_and_closes_the_connection() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request_id) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(a_reply().with_wrong_request_id())
        )
    })
    .await;
    let closure = peer.closed().await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(result, Err(RequestError::Protocol(error))
        if error == wrong_request_identifier_error(request_id)));
    assert!(matches!(closure, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn a_reply_for_another_operation_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::PublishAccepted))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == MessageError::from(protocol::ProtocolError::UnexpectedPacket)
    ));
}

#[tokio::test]
async fn an_incomplete_reply_at_stream_end_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(a_reply().truncated())
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Read(ReadFrameError::Truncated { .. }))
    ));
}

#[tokio::test]
async fn an_unsupported_reply_version_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe(a_topic_id()),
            peer.respond(a_reply().with_unsupported_version())
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == unsupported_version_error()
    ));
}
