use crate::fixtures::broker::a_broker;
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::publication_permissions::{SERVICE, a_controlled_broker, grant_player};
use crate::fixtures::topic::{a_topic_id, another_topic_id, capacity_for_two_messages};
use broker::domain::client::{ClientId, ClientRole};
use broker::domain::publication_errors::{PublicationPermissionError, RequestPublishError};
use broker::domain::subscription_error::SubscriptionError;
use broker::domain::topic_registry::PublishError;

#[test]
fn a_subscription_does_not_allow_a_player_to_publish() {
    let mut broker = a_controlled_broker().build();
    let message = a_message().build();
    let allocation = message.payload().as_ptr();

    let result = broker.request_publish(a_client_id(), message);

    assert!(
        matches!(result, Err(RequestPublishError::Unauthorized { client_id, message })
        if client_id == a_client_id() && message.payload().as_ptr() == allocation)
    );
    assert!(
        broker
            .dispatch_next_topic_message(a_topic_id())
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_disconnected_publisher_gets_its_original_message_back() {
    let mut broker = a_controlled_broker().build();
    broker.disconnect(a_client_id());
    let message = a_message().build();
    let allocation = message.payload().as_ptr();

    let result = broker.request_publish(a_client_id(), message);

    assert!(
        matches!(result, Err(RequestPublishError::ClientNotConnected { client_id, message })
        if client_id == a_client_id() && message.payload().as_ptr() == allocation)
    );
}

#[test]
fn a_service_can_publish_without_an_explicit_grant() {
    let mut broker = a_controlled_broker().build();

    broker
        .request_publish(SERVICE, a_message().build())
        .unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(report.queued_client_ids, [a_client_id()]);
    assert_eq!(report.message.payload(), a_payload());
}

#[test]
fn a_service_still_requires_a_registered_topic() {
    let mut broker = a_controlled_broker().build();

    let result = broker.request_publish(
        SERVICE,
        a_message().with_topic_id(another_topic_id()).build(),
    );

    assert!(
        matches!(result, Err(RequestPublishError::Publish(PublishError::TopicNotRegistered(message)))
        if message.topic_id() == another_topic_id())
    );
}

#[test]
fn an_authorized_publisher_still_receives_the_rejected_message_when_the_topic_is_full() {
    let mut broker = a_controlled_broker()
        .with_topic_capacity(a_topic_id(), 0)
        .build();
    grant_player(&mut broker);
    let message = a_message().build();
    let allocation = message.payload().as_ptr();

    let result = broker.request_publish(a_client_id(), message);

    assert!(
        matches!(result, Err(RequestPublishError::Publish(PublishError::TopicQueueFull(message)))
        if message.payload().as_ptr() == allocation)
    );
}

#[test]
fn a_service_grant_allows_publication_by_the_target_player() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    broker
        .request_publish(a_client_id(), a_message().build())
        .unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(report.queued_client_ids, [a_client_id()]);
}

#[test]
fn granting_the_same_permission_again_reports_no_change() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    let result = broker.request_grant_publication(SERVICE, a_client_id(), a_topic_id());

    assert_eq!(result, Ok(false));
}

#[test]
fn a_grant_does_not_authorize_a_different_player() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    let result = broker.request_publish(another_client_id(), a_message().build());

    assert!(
        matches!(result, Err(RequestPublishError::Unauthorized { client_id, .. })
        if client_id == another_client_id())
    );
}

#[test]
fn a_grant_does_not_authorize_a_different_topic() {
    let mut broker = a_controlled_broker()
        .with_topic_capacity(another_topic_id(), capacity_for_two_messages())
        .build();
    grant_player(&mut broker);

    let result = broker.request_publish(
        a_client_id(),
        a_message().with_topic_id(another_topic_id()).build(),
    );

    assert!(matches!(
        result,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}

#[test]
fn publication_permissions_do_not_allow_players_to_manage_subscriptions() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    let result = broker.request_unsubscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn a_player_cannot_grant_itself_publication_permission() {
    let mut broker = a_controlled_broker().build();

    let result = broker.request_grant_publication(a_client_id(), a_client_id(), a_topic_id());
    let publication = broker.request_publish(a_client_id(), a_message().build());

    assert_eq!(
        result,
        Err(PublicationPermissionError::Unauthorized(a_client_id()))
    );
    assert!(matches!(
        publication,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}

#[test]
fn a_player_cannot_revoke_another_players_permission() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    let result =
        broker.request_revoke_publication(another_client_id(), a_client_id(), a_topic_id());
    let publication = broker.request_publish(a_client_id(), a_message().build());

    assert_eq!(
        result,
        Err(PublicationPermissionError::Unauthorized(another_client_id()))
    );
    assert!(publication.is_ok());
}

#[test]
fn a_disconnected_service_cannot_change_publication_permissions() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);
    broker.disconnect(SERVICE);

    let grant = broker.request_grant_publication(SERVICE, another_client_id(), a_topic_id());
    let revoke = broker.request_revoke_publication(SERVICE, a_client_id(), a_topic_id());

    assert_eq!(
        grant,
        Err(PublicationPermissionError::ClientNotConnected(SERVICE))
    );
    assert_eq!(
        revoke,
        Err(PublicationPermissionError::ClientNotConnected(SERVICE))
    );
}

#[test]
fn a_preassigned_subscription_does_not_make_a_disconnected_target_eligible_for_grants() {
    let mut broker = a_broker()
        .without_messages()
        .without_clients()
        .with_client_role(SERVICE, ClientRole::Service)
        .build();

    let grant = broker.request_grant_publication(SERVICE, a_client_id(), a_topic_id());
    let revoke = broker.request_revoke_publication(SERVICE, a_client_id(), a_topic_id());

    assert_eq!(
        grant,
        Err(PublicationPermissionError::ClientNotConnected(a_client_id()))
    );
    assert_eq!(
        revoke,
        Err(PublicationPermissionError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn permission_changes_reject_unknown_target_clients() {
    let mut broker = a_controlled_broker().build();
    let unknown = ClientId(99);

    let grant = broker.request_grant_publication(SERVICE, unknown, a_topic_id());
    let revoke = broker.request_revoke_publication(SERVICE, unknown, a_topic_id());

    assert_eq!(
        grant,
        Err(PublicationPermissionError::ClientNotConnected(unknown))
    );
    assert_eq!(
        revoke,
        Err(PublicationPermissionError::ClientNotConnected(unknown))
    );
}

#[test]
fn permission_changes_require_a_registered_topic_and_cannot_create_future_grants() {
    let mut broker = a_controlled_broker().build();

    let grant = broker.request_grant_publication(SERVICE, a_client_id(), another_topic_id());
    let revoke = broker.request_revoke_publication(SERVICE, a_client_id(), another_topic_id());
    broker.register_topic(another_topic_id(), capacity_for_two_messages());
    let publication = broker.request_publish(
        a_client_id(),
        a_message().with_topic_id(another_topic_id()).build(),
    );

    assert_eq!(
        grant,
        Err(PublicationPermissionError::TopicNotRegistered(
            another_topic_id()
        ))
    );
    assert_eq!(
        revoke,
        Err(PublicationPermissionError::TopicNotRegistered(
            another_topic_id()
        ))
    );
    assert!(matches!(
        publication,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}

#[test]
fn revoking_a_grant_is_idempotent_and_blocks_later_publication() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    let first = broker.request_revoke_publication(SERVICE, a_client_id(), a_topic_id());
    let repeated = broker.request_revoke_publication(SERVICE, a_client_id(), a_topic_id());
    let publication = broker.request_publish(a_client_id(), a_message().build());

    assert_eq!(first, Ok(true));
    assert_eq!(repeated, Ok(false));
    assert!(matches!(
        publication,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}

#[test]
fn revoking_publication_permission_keeps_the_subscription() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);

    broker
        .request_revoke_publication(SERVICE, a_client_id(), a_topic_id())
        .unwrap();
    broker
        .request_publish(SERVICE, a_message().build())
        .unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(report.queued_client_ids, [a_client_id()]);
}

#[test]
fn a_reconnected_player_does_not_retain_its_previous_grants() {
    let mut broker = a_controlled_broker().build();
    grant_player(&mut broker);
    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    let result = broker.request_publish(a_client_id(), a_message().build());

    assert!(matches!(
        result,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}

#[test]
fn granting_publication_permission_does_not_create_a_subscription() {
    let mut broker = a_controlled_broker().without_subscriptions().build();
    grant_player(&mut broker);

    broker
        .request_publish(a_client_id(), a_message().build())
        .unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert!(report.queued_client_ids.is_empty());
}
