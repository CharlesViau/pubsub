use crate::fixtures::authentication::an_authenticated_identity;
use crate::fixtures::broker::a_broker;
use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::topic::{a_topic_id, capacity_for_two_messages};
use broker::domain::client::ClientRole;
use broker::domain::subscription_error::SubscriptionError;

#[test]
fn an_authenticated_player_keeps_its_account_identity() {
    let mut broker = a_broker().without_clients().build();
    let identity = an_authenticated_identity();

    broker.connect_authenticated_player(
        a_client_id(),
        identity.clone(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    assert_eq!(
        broker.authenticated_identity(a_client_id()),
        Some(&identity)
    );
}

#[test]
fn an_authenticated_player_cannot_promote_itself_to_service() {
    let mut broker = a_broker().without_clients().build();
    broker.connect_authenticated_player(
        a_client_id(),
        an_authenticated_identity(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn disconnecting_removes_the_authenticated_identity() {
    let mut broker = a_broker().without_clients().build();
    broker.connect_authenticated_player(
        a_client_id(),
        an_authenticated_identity(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    broker.disconnect(a_client_id());

    assert_eq!(broker.authenticated_identity(a_client_id()), None);
}

#[test]
fn an_active_authenticated_player_keeps_its_identity_when_connected_again() {
    let mut broker = a_broker().without_clients().build();
    let identity = an_authenticated_identity();
    broker.connect_authenticated_player(
        a_client_id(),
        identity.clone(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    broker.connect_with_role(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        an_open_connection(),
    );

    assert_eq!(
        broker.authenticated_identity(a_client_id()),
        Some(&identity)
    );
}

#[test]
fn an_active_service_cannot_be_reassigned_as_an_authenticated_player() {
    let mut broker = a_broker().without_clients().without_subscriptions().build();
    broker.connect_with_role(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        an_open_connection(),
    );

    broker.connect_authenticated_player(
        a_client_id(),
        an_authenticated_identity(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let requested = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(requested, Ok(true));
}

#[test]
fn an_active_service_does_not_acquire_an_unrelated_account_identity() {
    let mut broker = a_broker().without_clients().build();
    broker.connect_with_role(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        an_open_connection(),
    );

    broker.connect_authenticated_player(
        a_client_id(),
        an_authenticated_identity(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    assert_eq!(broker.authenticated_identity(a_client_id()), None);
}

#[test]
fn reconnecting_without_credentials_does_not_retain_an_account_identity() {
    let mut broker = a_broker().without_clients().build();
    broker.connect_authenticated_player(
        a_client_id(),
        an_authenticated_identity(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    broker.disconnect(a_client_id());

    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );

    assert_eq!(broker.authenticated_identity(a_client_id()), None);
}
