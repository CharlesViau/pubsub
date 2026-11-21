use super::super::notifications::DeliveryNotifications;
use super::fixtures::*;
use std::sync::Arc;

#[tokio::test]
async fn only_successfully_queued_clients_are_notified() {
    let notifications = DeliveryNotifications::default();
    let queued = notifications.register(a_client_id());
    let full = notifications.register(a_full_client_id());
    let disconnected = notifications.register(a_disconnected_client_id());

    notifications.notify(&[a_report()]);
    let ready = [
        is_ready(queued.notified()).await,
        is_ready(full.notified()).await,
        is_ready(disconnected.notified()).await,
    ];

    assert_eq!(ready, [true, false, false]);
}

#[tokio::test]
async fn repeated_delivery_notifications_are_coalesced() {
    let notifications = DeliveryNotifications::default();
    let ready = notifications.register(a_client_id());

    notifications.notify(&[a_report(), a_report()]);
    let readiness = [
        is_ready(ready.notified()).await,
        is_ready(ready.notified()).await,
    ];

    assert_eq!(readiness, [true, false]);
}

#[test]
fn registering_an_existing_client_preserves_its_notification() {
    let notifications = DeliveryNotifications::default();
    let first = notifications.register(a_client_id());

    let second = notifications.register(a_client_id());

    assert!(Arc::ptr_eq(&first, &second));
}

#[tokio::test]
async fn removing_a_client_stops_notifications_to_its_previous_session() {
    let notifications = DeliveryNotifications::default();
    let previous = notifications.register(a_client_id());

    notifications.remove(a_client_id());
    let current = notifications.register(a_client_id());
    notifications.notify(&[a_report()]);
    let readiness = [
        is_ready(previous.notified()).await,
        is_ready(current.notified()).await,
    ];

    assert_eq!(readiness, [false, true]);
}
