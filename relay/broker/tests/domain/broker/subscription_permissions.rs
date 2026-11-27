use crate::fixtures::broker::{a_broker, a_service_broker};
use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::payload::another_payload;
use crate::fixtures::topic::{a_topic_id, capacity_for_two_messages};
use broker::domain::client::ClientRole;
use broker::domain::subscription_error::SubscriptionError;

#[test]
fn a_player_cannot_request_a_subscription() {
    let mut broker = a_broker().without_subscriptions().build();

    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn a_denied_subscription_does_not_add_a_recipient() {
    let mut broker = a_broker()
        .without_subscriptions()
        .without_dispatched_messages()
        .build();

    let _rejected = broker.request_subscribe(a_client_id(), a_topic_id());
    let report = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert!(report.queued_client_ids.is_empty());
}

#[test]
fn a_player_cannot_request_unsubscription() {
    let mut broker = a_broker().build();

    let result = broker.request_unsubscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn a_denied_unsubscription_preserves_delivery() {
    let mut broker = a_broker().without_dispatched_messages().build();

    let _rejected = broker.request_unsubscribe(a_client_id(), a_topic_id());
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let delivered = broker
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();

    assert_eq!(delivered.payload(), another_payload());
}

#[test]
fn a_service_can_request_a_subscription() {
    let mut broker = a_service_broker().without_subscriptions().build();

    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(true));
}

#[test]
fn a_service_subscription_request_is_idempotent() {
    let mut broker = a_service_broker().build();

    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(false));
}

#[test]
fn a_service_can_request_unsubscription() {
    let mut broker = a_service_broker().build();

    let result = broker.request_unsubscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(true));
}

#[test]
fn a_service_cannot_subscribe_to_an_unknown_topic() {
    let mut broker = a_service_broker().without_topics().build();

    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(
        result,
        Err(SubscriptionError::TopicNotRegistered(a_topic_id()))
    );
}

#[test]
fn a_disconnected_service_cannot_request_a_subscription() {
    let mut broker = a_service_broker().build();
    broker.disconnect(a_client_id());

    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(
        result,
        Err(SubscriptionError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn a_disconnected_service_cannot_request_unsubscription() {
    let mut broker = a_service_broker().build();
    broker.disconnect(a_client_id());

    let result = broker.request_unsubscribe(a_client_id(), a_topic_id());

    assert_eq!(
        result,
        Err(SubscriptionError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn a_preassigned_subscription_does_not_authorize_a_disconnected_client() {
    let mut broker = a_broker().without_clients().build();

    let result = broker.request_unsubscribe(a_client_id(), a_topic_id());

    assert_eq!(
        result,
        Err(SubscriptionError::ClientNotConnected(a_client_id()))
    );
}

#[test]
fn a_preassigned_subscription_preserves_the_role_assigned_on_connection() {
    let mut broker = a_broker().without_clients().build();

    broker.connect_with_role(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let result = broker.request_unsubscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(true));
}

#[test]
fn trusted_subscriptions_allow_player_delivery() {
    let mut broker = a_broker()
        .without_subscriptions()
        .without_dispatched_messages()
        .build();

    broker.subscribe(a_client_id(), a_topic_id()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();
    let delivered = broker
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();

    assert_eq!(delivered.payload(), another_payload());
}

#[test]
fn connecting_an_active_player_again_cannot_elevate_its_role() {
    let mut broker = a_broker().without_subscriptions().build();

    broker.connect_with_role(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn connecting_an_active_service_again_preserves_its_role() {
    let mut broker = a_service_broker().without_subscriptions().build();

    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(true));
}

#[test]
fn a_reconnected_player_does_not_retain_service_permissions() {
    let mut broker = a_service_broker().build();
    broker.disconnect(a_client_id());

    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn a_reconnected_client_can_receive_a_new_service_role() {
    let mut broker = a_broker().build();
    broker.disconnect(a_client_id());

    broker.connect_with_role(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let result = broker.request_subscribe(a_client_id(), a_topic_id());

    assert_eq!(result, Ok(true));
}
