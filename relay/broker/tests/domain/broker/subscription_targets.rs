use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::client_connection::an_open_connection;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::subscription_targets::{
    SERVICE, a_subscription_broker, dispatch_publication, unknown_client_id,
};
use crate::fixtures::topic::{a_topic_id, another_topic_id, capacity_for_two_messages};
use broker::domain::client::ClientRole;
use broker::domain::publication_errors::RequestPublishError;
use broker::domain::subscription_error::SubscriptionError;
use std::collections::HashSet;
use std::sync::Arc;

#[test]
fn a_service_subscribes_the_target_without_subscribing_itself() {
    let mut broker = a_subscription_broker().build();

    let subscribed = broker.request_subscribe_client(SERVICE, a_client_id(), a_topic_id());
    let report = dispatch_publication(&mut broker);

    assert_eq!(
        (subscribed, report.queued_client_ids),
        (Ok(true), vec![a_client_id()])
    );
}

#[test]
fn subscribing_the_same_target_twice_reports_only_one_change() {
    let mut broker = a_subscription_broker().build();

    let results = [
        broker.request_subscribe_client(SERVICE, a_client_id(), a_topic_id()),
        broker.request_subscribe_client(SERVICE, a_client_id(), a_topic_id()),
    ];

    assert_eq!(results, [Ok(true), Ok(false)]);
}

#[test]
fn unsubscribing_the_same_target_twice_reports_only_one_change() {
    let mut broker = a_subscription_broker()
        .with_subscription(a_client_id(), a_topic_id())
        .build();

    let results = [
        broker.request_unsubscribe_client(SERVICE, a_client_id(), a_topic_id()),
        broker.request_unsubscribe_client(SERVICE, a_client_id(), a_topic_id()),
    ];

    assert_eq!(results, [Ok(true), Ok(false)]);
}

#[test]
fn unsubscribing_a_target_preserves_the_other_recipients() {
    let mut broker = a_subscription_broker()
        .with_subscription(a_client_id(), a_topic_id())
        .with_subscription(another_client_id(), a_topic_id())
        .with_subscription(SERVICE, a_topic_id())
        .build();

    broker
        .request_unsubscribe_client(SERVICE, a_client_id(), a_topic_id())
        .unwrap();
    let recipients: HashSet<_> = dispatch_publication(&mut broker)
        .queued_client_ids
        .into_iter()
        .collect();

    assert_eq!(recipients, HashSet::from([SERVICE, another_client_id()]));
}

#[test]
fn a_player_cannot_subscribe_another_client() {
    let mut broker = a_subscription_broker().build();

    let result = broker.request_subscribe_client(a_client_id(), another_client_id(), a_topic_id());
    let report = dispatch_publication(&mut broker);

    assert_eq!(
        (result, report.queued_client_ids.is_empty()),
        (Err(SubscriptionError::Unauthorized(a_client_id())), true)
    );
}

#[test]
fn a_player_cannot_subscribe_itself_through_the_targeted_operation() {
    let mut broker = a_subscription_broker().build();

    let result = broker.request_subscribe_client(a_client_id(), a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn a_player_cannot_unsubscribe_another_client() {
    let mut broker = a_subscription_broker()
        .with_subscription(another_client_id(), a_topic_id())
        .build();

    let result =
        broker.request_unsubscribe_client(a_client_id(), another_client_id(), a_topic_id());
    let report = dispatch_publication(&mut broker);

    assert_eq!(
        (result, report.queued_client_ids),
        (
            Err(SubscriptionError::Unauthorized(a_client_id())),
            vec![another_client_id()]
        )
    );
}

#[test]
fn a_player_cannot_unsubscribe_itself_through_the_targeted_operation() {
    let mut broker = a_subscription_broker()
        .with_subscription(a_client_id(), a_topic_id())
        .build();

    let result = broker.request_unsubscribe_client(a_client_id(), a_client_id(), a_topic_id());

    assert_eq!(result, Err(SubscriptionError::Unauthorized(a_client_id())));
}

#[test]
fn a_disconnected_service_cannot_change_another_clients_subscription() {
    let mut broker = a_subscription_broker().build();
    broker.disconnect(SERVICE);

    let results = [
        broker.request_subscribe_client(SERVICE, a_client_id(), a_topic_id()),
        broker.request_unsubscribe_client(SERVICE, a_client_id(), a_topic_id()),
    ];

    assert_eq!(
        results,
        [Err(SubscriptionError::ClientNotConnected(SERVICE)); 2]
    );
}

#[test]
fn an_unknown_target_cannot_acquire_a_subscription_when_it_connects() {
    let mut broker = a_subscription_broker().build();
    let target = unknown_client_id();

    let results = [
        broker.request_subscribe_client(SERVICE, target, a_topic_id()),
        broker.request_unsubscribe_client(SERVICE, target, a_topic_id()),
    ];
    broker.connect(target, capacity_for_two_messages(), an_open_connection());
    let report = dispatch_publication(&mut broker);

    assert_eq!(
        (results, report.queued_client_ids.is_empty()),
        (
            [Err(SubscriptionError::ClientNotConnected(target)); 2],
            true
        )
    );
}

#[test]
fn a_disconnected_placeholder_keeps_its_preassigned_subscription() {
    let mut broker = a_subscription_broker()
        .without_clients()
        .with_client_role(SERVICE, ClientRole::Service)
        .with_subscription(a_client_id(), a_topic_id())
        .build();

    let results = [
        broker.request_subscribe_client(SERVICE, a_client_id(), a_topic_id()),
        broker.request_unsubscribe_client(SERVICE, a_client_id(), a_topic_id()),
    ];
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let report = dispatch_publication(&mut broker);

    assert_eq!(
        (results, report.queued_client_ids),
        (
            [Err(SubscriptionError::ClientNotConnected(a_client_id())); 2],
            vec![a_client_id()]
        )
    );
}

#[test]
fn targeted_subscription_changes_require_a_registered_topic() {
    let mut broker = a_subscription_broker().build();

    let results = [
        broker.request_subscribe_client(SERVICE, a_client_id(), another_topic_id()),
        broker.request_unsubscribe_client(SERVICE, a_client_id(), another_topic_id()),
    ];

    assert_eq!(
        results,
        [Err(SubscriptionError::TopicNotRegistered(another_topic_id())); 2]
    );
}

#[test]
fn disconnecting_a_target_removes_its_service_assigned_subscription() {
    let mut broker = a_subscription_broker().build();
    broker
        .request_subscribe_client(SERVICE, a_client_id(), a_topic_id())
        .unwrap();

    broker.disconnect(a_client_id());
    broker.connect(
        a_client_id(),
        capacity_for_two_messages(),
        an_open_connection(),
    );
    let report = dispatch_publication(&mut broker);

    assert!(report.queued_client_ids.is_empty());
}

#[test]
fn unsubscribing_a_target_keeps_its_already_queued_message() {
    let mut broker = a_subscription_broker()
        .with_subscription(a_client_id(), a_topic_id())
        .build();
    let queued = dispatch_publication(&mut broker).message;

    broker
        .request_unsubscribe_client(SERVICE, a_client_id(), a_topic_id())
        .unwrap();
    let later = dispatch_publication(&mut broker);
    let delivered = broker
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();
    let remaining = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(
        (
            Arc::ptr_eq(&delivered, &queued),
            remaining.is_none(),
            later.queued_client_ids.is_empty()
        ),
        (true, true, true)
    );
}

#[test]
fn a_service_assigned_subscription_does_not_authorize_publication() {
    let mut broker = a_subscription_broker().build();
    broker
        .request_subscribe_client(SERVICE, a_client_id(), a_topic_id())
        .unwrap();

    let result = broker.request_publish(a_client_id(), a_message().build());

    assert!(
        matches!(result, Err(RequestPublishError::Unauthorized { client_id, .. }) if client_id == a_client_id())
    );
}

#[test]
fn a_service_can_target_its_own_subscription() {
    let mut broker = a_subscription_broker().build();

    let results = [
        broker.request_subscribe_client(SERVICE, SERVICE, a_topic_id()),
        broker.request_unsubscribe_client(SERVICE, SERVICE, a_topic_id()),
    ];

    assert_eq!(results, [Ok(true), Ok(true)]);
}
