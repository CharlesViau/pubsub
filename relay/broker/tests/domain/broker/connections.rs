use crate::fixtures::authentication::an_authenticated_identity;
use crate::fixtures::broker::a_broker;
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::client_connection::{
    a_broker_with_connected_service, a_broker_with_pending_delivery, a_client_connection,
    a_connected_client,
};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::topic::{
    a_topic_id, another_topic_id, capacity_for_one_message, capacity_for_two_messages,
};
use broker::domain::client::{Client, ClientConnection, ClientDisconnectReason, ClientRole};
use broker::domain::client_registry::ClientRegistry;
use broker::domain::publication_errors::{PublicationPermissionError, RequestPublishError};
use broker::domain::subscription_error::SubscriptionError;
use std::sync::Arc;

#[test]
fn registering_a_connection_preserves_preassigned_subscriptions() {
    let connection = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();

    let registered = broker.register_client(a_connected_client(connection.clone()));
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (
            registered,
            report.queued_client_ids,
            connection.delivery_requests()
        ),
        (true, vec![a_client_id()], 1)
    );
}

#[test]
fn registering_a_client_indexes_its_existing_subscriptions() {
    let connection = a_client_connection();
    let mut client = a_connected_client(connection.clone());
    client.add_subscription(a_topic_id());
    let mut broker = a_broker()
        .without_clients()
        .without_subscriptions()
        .without_messages()
        .build();

    let registered = broker.register_client(client);
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (
            registered,
            report.queued_client_ids,
            connection.delivery_requests()
        ),
        (true, vec![a_client_id()], 1)
    );
}

#[test]
fn rejecting_an_unknown_subscription_preserves_preassigned_subscriptions() {
    let rejected = a_client_connection();
    let replacement = a_client_connection();
    let mut client = a_connected_client(rejected.clone());
    client.add_subscription(another_topic_id());
    let mut broker = a_broker().without_clients().without_messages().build();

    let registered = broker.register_client(client);
    let replacement_registered = broker.register_client(a_connected_client(replacement.clone()));
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (
            registered,
            replacement_registered,
            report.queued_client_ids,
            rejected.close_reasons(),
            replacement.close_reasons(),
        ),
        (
            false,
            true,
            vec![a_client_id()],
            vec![ClientDisconnectReason::Disconnected],
            vec![],
        )
    );
}

#[test]
fn rejecting_an_unknown_subscription_does_not_close_a_shared_active_connection() {
    let connection = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();
    assert!(broker.register_client(a_connected_client(connection.clone())));
    let mut rejected = a_connected_client(connection.clone());
    rejected.add_subscription(another_topic_id());

    let registered = broker.register_client(rejected);
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (
            registered,
            report.queued_client_ids,
            connection.close_reasons()
        ),
        (false, vec![a_client_id()], vec![])
    );
}

#[test]
fn registering_an_active_client_rejects_only_the_new_connection() {
    let existing = a_client_connection();
    let rejected = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();
    assert!(broker.register_client(a_connected_client(existing.clone())));
    broker.publish(a_message().build()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();

    let registered = broker.register_client(a_connected_client(rejected.clone()));
    let message = broker.take_next_message_for_client(a_client_id()).unwrap();
    let active = broker.client_connections();
    let expected: Arc<dyn ClientConnection> = existing.clone();

    assert_eq!(
        (
            registered,
            message.is_some(),
            active.len() == 1 && Arc::ptr_eq(&active[0], &expected),
            existing.close_reasons(),
            rejected.close_reasons()
        ),
        (
            false,
            true,
            true,
            vec![],
            vec![ClientDisconnectReason::Disconnected]
        )
    );
}

#[test]
fn rejecting_registration_with_the_same_connection_does_not_close_the_active_client() {
    let connection = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();
    assert!(broker.register_client(a_connected_client(connection.clone())));

    let registered = broker.register_client(a_connected_client(connection.clone()));
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (
            registered,
            report.queued_client_ids,
            connection.close_reasons()
        ),
        (false, vec![a_client_id()], vec![])
    );
}

#[test]
fn disconnecting_closes_a_captured_connection_once_and_removes_it_from_future_captures() {
    let connection = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();
    assert!(broker.register_client(a_connected_client(connection.clone())));
    let captured = broker.client_connections();

    broker.disconnect(a_client_id());
    broker.disconnect(a_client_id());
    let remaining = broker.client_connections();
    drop(broker);

    assert_eq!(
        (captured.len(), remaining.len(), connection.close_reasons()),
        (1, 0, vec![ClientDisconnectReason::Disconnected])
    );
}

#[test]
fn reliable_overflow_closes_with_resynchronization_before_forgetting_the_client() {
    let connection = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();
    assert!(broker.register_client(Client::new_with_connection(
        a_client_id(),
        ClientRole::Player,
        capacity_for_one_message(),
        connection.clone(),
    )));
    broker.publish(a_message().build()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();

    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();
    let remaining = broker.client_connections();
    broker.disconnect(a_client_id());
    drop(broker);

    assert_eq!(
        (
            report.full_client_ids,
            remaining.len(),
            connection.close_reasons()
        ),
        (
            vec![a_client_id()],
            0,
            vec![ClientDisconnectReason::ResynchronizationRequired]
        )
    );
}

#[test]
fn a_registered_authenticated_connection_keeps_its_identity_and_player_permissions() {
    let connection = a_client_connection();
    let identity = an_authenticated_identity();
    let mut broker = a_broker().without_clients().without_messages().build();

    let registered = broker.register_client(Client::new_authenticated_with_connection(
        a_client_id(),
        identity.clone(),
        capacity_for_two_messages(),
        connection,
    ));
    let subscription = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(
        (
            registered,
            broker.authenticated_identity(a_client_id()),
            subscription
        ),
        (
            true,
            Some(&identity),
            Err(SubscriptionError::Unauthorized(a_client_id()))
        )
    );
}

#[test]
fn connection_capture_excludes_unconnected_subscription_placeholders() {
    let connection = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();
    let connected = Client::new_with_connection(
        another_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        connection.clone(),
    );
    assert!(broker.register_client(connected));
    let expected: Arc<dyn ClientConnection> = connection;

    let captured = broker.client_connections();

    assert!(captured.len() == 1 && Arc::ptr_eq(&captured[0], &expected));
}

#[test]
fn registering_a_disconnected_client_does_not_consume_preassigned_subscriptions() {
    let mut registry = ClientRegistry::default();
    registry.connect(
        a_client_id(),
        capacity_for_two_messages(),
        a_client_connection(),
    );
    let disconnected = registry
        .disconnect_with_reason(
            a_client_id(),
            broker::domain::client::ClientDisconnectReason::Disconnected,
        )
        .unwrap();
    let mut broker = a_broker().without_clients().without_messages().build();

    let registered = broker.register_client(disconnected);
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        a_client_connection(),
    );
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (registered, report.queued_client_ids),
        (false, vec![a_client_id()])
    );
}

#[test]
fn a_peer_closed_service_cannot_subscribe() {
    let connection = a_client_connection();
    let mut broker = a_broker_with_connected_service(connection.clone());
    connection.close_from_peer();

    let subscription = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(
        subscription,
        Err(SubscriptionError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn a_peer_closed_service_cannot_publish() {
    let connection = a_client_connection();
    let mut broker = a_broker_with_connected_service(connection.clone());
    connection.close_from_peer();

    let publication = broker.request_publish(a_client_id(), a_message().build());

    assert!(
        matches!(publication, Err(RequestPublishError::ClientNotConnected { client_id, .. })
        if client_id == a_client_id())
    );
}

#[test]
fn a_peer_closed_service_cannot_grant_publication() {
    let connection = a_client_connection();
    let mut broker = a_broker_with_connected_service(connection.clone());
    connection.close_from_peer();

    let permission = broker.request_grant_publication(a_client_id(), a_client_id(), a_topic_id());

    assert_eq!(
        permission,
        Err(PublicationPermissionError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn rejecting_a_peer_closed_candidate_preserves_preassigned_subscriptions() {
    let closed = a_client_connection();
    let candidate = a_connected_client(closed.clone());
    let replacement = a_client_connection();
    let mut broker = a_broker().without_clients().without_messages().build();

    closed.close_from_peer();
    let registered = broker.register_client(candidate);
    broker.register_client(a_connected_client(replacement));
    broker.publish(a_message().build()).unwrap();
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert_eq!(
        (registered, report.queued_client_ids),
        (false, vec![a_client_id()])
    );
}

#[test]
fn a_peer_closed_incumbent_rejects_a_replacement_until_explicit_disconnect() {
    let existing = a_client_connection();
    let rejected = a_client_connection();
    let mut broker = a_broker_with_pending_delivery(existing.clone());
    existing.close_from_peer();

    let registered = broker.register_client(a_connected_client(rejected.clone()));

    assert_eq!(
        (registered, rejected.close_reasons()),
        (false, vec![ClientDisconnectReason::Disconnected])
    );
}

#[test]
fn reconnecting_after_explicit_disconnect_starts_with_an_empty_mailbox() {
    let existing = a_client_connection();
    let mut broker = a_broker_with_pending_delivery(existing.clone());
    existing.close_from_peer();

    broker.disconnect(a_client_id());
    let reconnected = broker.register_client(a_connected_client(a_client_connection()));
    let delivery = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert!(reconnected && delivery.is_none());
}
