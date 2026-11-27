use super::fixtures::*;
use communication::quic::ConnectionError;

#[tokio::test]
async fn a_client_reports_connected_while_its_quic_transport_is_open() {
    let connection = a_connection_pair().await;
    let client = connection.connected_client(a_client_id(), capacity_for_one());

    let connected = client.is_connected();
    connection.close().await;

    assert!(connected);
}

#[tokio::test]
async fn a_client_reports_disconnected_after_its_transport_is_closed_locally() {
    let connection = a_connection_pair().await;
    let client = connection.connected_client(a_client_id(), capacity_for_one());

    connection
        .server
        .close_with_explanation(b"local transport closed");
    let connected = client.is_connected();
    connection.close().await;

    assert!(!connected);
}

#[tokio::test]
async fn a_client_reports_disconnected_after_observing_its_peer_close() {
    let connection = a_connection_pair().await;
    let client = connection.connected_client(a_client_id(), capacity_for_one());

    connection
        .client
        .close_with_explanation(b"peer transport closed");
    complete(connection.server.closed()).await;
    let connected = client.is_connected();
    connection.close().await;

    assert!(!connected);
}

#[tokio::test]
async fn dispatch_notifies_queued_clients_and_closes_only_reliable_overflow_connections() {
    let queued = a_connection_pair().await;
    let full = a_connection_pair().await;
    let unsubscribed = a_connection_pair().await;
    let mut broker = a_broker_with_recipients(&queued, &full, &unsubscribed).await;

    dispatch(&mut broker, another_message());
    let ready = [
        is_ready(queued.delivery_ready()).await,
        is_ready(full.delivery_ready()).await,
        is_ready(unsubscribed.delivery_ready()).await,
    ];
    let closed = [
        queued.server.ensure_open().err(),
        full.server.ensure_open().err(),
        unsubscribed.server.ensure_open().err(),
    ];
    queued.close().await;
    full.close().await;
    unsubscribed.close().await;

    assert_eq!(ready, [true, false, false]);
    assert!(matches!(
        closed,
        [None, Some(ConnectionError::LocallyClosed), None]
    ));
}

#[tokio::test]
async fn repeated_delivery_notifications_are_coalesced() {
    let connection = a_connection_pair().await;
    let mut broker = a_delivery_broker();
    connection.subscribe(&mut broker, a_client_id(), capacity_for_two());

    dispatch(&mut broker, a_message());
    dispatch(&mut broker, another_message());
    let readiness = [
        is_ready(connection.delivery_ready()).await,
        is_ready(connection.delivery_ready()).await,
    ];
    connection.close().await;

    assert_eq!(readiness, [true, false]);
}

#[tokio::test]
async fn registering_an_existing_client_preserves_its_connection_and_notification() {
    let connection = a_connection_pair().await;
    let mut broker = a_delivery_broker();
    connection.subscribe(&mut broker, a_client_id(), capacity_for_two());

    let registered_again = connection.register(&mut broker, a_client_id(), capacity_for_one());
    dispatch(&mut broker, a_message());
    let notified = is_ready(connection.delivery_ready()).await;
    let still_open = connection.server.ensure_open().is_ok();
    connection.close().await;

    assert!(!registered_again);
    assert!(notified && still_open);
}

#[tokio::test]
async fn removing_a_client_stops_notifications_to_its_previous_connection() {
    let previous = a_connection_pair().await;
    let current = a_connection_pair().await;
    let mut broker = a_delivery_broker();
    previous.subscribe(&mut broker, a_client_id(), capacity_for_two());

    broker.disconnect(a_client_id());
    current.subscribe(&mut broker, a_client_id(), capacity_for_two());
    dispatch(&mut broker, a_message());
    let readiness = [
        is_ready(previous.delivery_ready()).await,
        is_ready(current.delivery_ready()).await,
    ];
    previous.close().await;
    current.close().await;

    assert_eq!(readiness, [false, true]);
}

#[tokio::test]
async fn unreliable_overflow_keeps_the_full_recipient_connected() {
    let connection = a_connection_pair().await;
    let mut broker = a_delivery_broker();
    connection.subscribe(&mut broker, a_client_id(), capacity_for_one());
    dispatch(&mut broker, a_message());
    complete(connection.delivery_ready()).await;

    dispatch(&mut broker, an_unreliable_message());
    let closed = connection.server.ensure_open().err();
    let notified = is_ready(connection.delivery_ready()).await;
    connection.close().await;

    assert!(closed.is_none());
    assert!(!notified);
}
