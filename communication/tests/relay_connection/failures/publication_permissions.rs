use crate::fixtures::scripted_server::{
    a_reply, a_scripted_server, wrong_request_identifier_error,
};
use crate::fixtures::{a_client_id, a_publication_permission, a_topic_id, within_timeout};
use communication::quic::ReadFrameError;
use communication::{MessageError, RequestError};
use protocol::{Packet, PublicationPermissionRejection};

#[tokio::test]
async fn granting_publication_sends_the_target_client_and_topic() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request) = within_timeout(async {
        tokio::join!(
            client.grant_publication(a_client_id(), a_topic_id()),
            peer.respond_to_publication_permission(
                a_reply().with_packet(Packet::PublicationGranted)
            )
        )
    })
    .await;
    result.unwrap();
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(
        request,
        Packet::GrantPublication(a_publication_permission())
    );
}

#[tokio::test]
async fn revoking_publication_sends_the_target_client_and_topic() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request) = within_timeout(async {
        tokio::join!(
            client.revoke_publication(a_client_id(), a_topic_id()),
            peer.respond_to_publication_permission(
                a_reply().with_packet(Packet::PublicationRevoked)
            )
        )
    })
    .await;
    result.unwrap();
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(
        request,
        Packet::RevokePublication(a_publication_permission())
    );
}

#[tokio::test]
async fn a_rejected_grant_reports_the_server_reason() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.grant_publication(a_client_id(), a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::GrantPublicationRejected(
                PublicationPermissionRejection::Unauthorized
            )))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::PublicationPermissionRejected(
            PublicationPermissionRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_rejected_revocation_reports_the_server_reason() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.revoke_publication(a_client_id(), a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::RevokePublicationRejected(
                PublicationPermissionRejection::ClientNotConnected
            )))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::PublicationPermissionRejected(
            PublicationPermissionRejection::ClientNotConnected
        ))
    ));
}

#[tokio::test]
async fn publication_permission_replies_must_match_the_request_identifier() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request_id) = within_timeout(async {
        tokio::join!(
            client.grant_publication(a_client_id(), a_topic_id()),
            peer.respond(
                a_reply()
                    .with_packet(Packet::PublicationGranted)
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
async fn a_revocation_reply_cannot_complete_a_publication_grant() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.grant_publication(a_client_id(), a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::PublicationRevoked))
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
async fn an_incomplete_publication_permission_reply_at_stream_end_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.grant_publication(a_client_id(), a_topic_id()),
            peer.respond_to_publication_permission(
                a_reply()
                    .with_packet(Packet::PublicationGranted)
                    .truncated()
            )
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
