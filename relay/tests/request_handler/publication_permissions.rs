use crate::fixtures::client::a_client_id;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::request_handler::a_response_buffer;
use crate::fixtures::request_handler::publication_permissions::*;
use crate::request_handler::HandleRequestError;
use broker::RequestPublishError;
use protocol::{Packet, PublicationPermissionRejection};

#[tokio::test]
async fn a_full_queue_rejects_the_grant_without_allowing_publication() {
    let exchange = a_permission_exchange().with_full_command_queue().build();

    let outcome = exchange.handle(a_grant_request()).await;
    let mut stopped = exchange.finish().await;
    let publication = stopped.request_publish(a_client_id(), a_message().build());

    assert_eq!(
        outcome,
        a_permission_reply(
            a_grant_request(),
            Packet::GrantPublicationRejected(PublicationPermissionRejection::BrokerBusy),
        )
    );
    assert!(matches!(
        publication,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}

#[tokio::test]
async fn a_full_queue_rejects_revocation_without_removing_permission() {
    let exchange = a_permission_exchange()
        .with_granted_publication()
        .with_full_command_queue()
        .build();

    let outcome = exchange.handle(a_revocation_request()).await;
    let mut stopped = exchange.finish().await;
    let publication = stopped.request_publish(a_client_id(), a_message().build());

    assert_eq!(
        outcome,
        a_permission_reply(
            a_revocation_request(),
            Packet::RevokePublicationRejected(PublicationPermissionRejection::BrokerBusy),
        )
    );
    assert!(publication.is_ok());
}

#[tokio::test]
async fn a_grant_against_a_closed_broker_returns_no_wire_response() {
    let mut exchange = a_permission_exchange().build();
    exchange.close_broker();

    let outcome = exchange.handle(a_grant_request()).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::BrokerClosed), a_response_buffer())
    );
}

#[tokio::test]
async fn a_revocation_against_a_closed_broker_returns_no_wire_response() {
    let mut exchange = a_permission_exchange().build();
    exchange.close_broker();

    let outcome = exchange.handle(a_revocation_request()).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::BrokerClosed), a_response_buffer())
    );
}

#[tokio::test]
async fn a_lost_grant_reply_returns_no_wire_response() {
    let mut exchange = a_permission_exchange().build();

    let outcome = exchange.lose_reply(a_grant_request()).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::ReplyLost), a_response_buffer())
    );
}

#[tokio::test]
async fn a_lost_revocation_reply_returns_no_wire_response() {
    let mut exchange = a_permission_exchange().build();

    let outcome = exchange.lose_reply(a_revocation_request()).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::ReplyLost), a_response_buffer())
    );
}
