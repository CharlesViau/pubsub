use crate::fixtures::limits::*;
use crate::fixtures::{is_pending, within_timeout};
use std::sync::Arc;
use std::time::Duration;
use transport::quic::{ConnectionError, ConnectionLimitsError, LimitServerError, TransportConfig};

#[tokio::test]
async fn a_limited_server_lets_its_client_open_the_permitted_streams() {
    let exchange = a_limited_connection()
        .with_server_limits(some_limits().build(), ONE_TWO_WAY_STREAM)
        .connect()
        .await;

    let opened = within_timeout(exchange.client.as_ref().unwrap().open_bi()).await;
    let is_open = opened.is_ok();
    drop(opened);
    exchange.close().await;

    assert!(is_open);
}

#[tokio::test]
async fn a_limited_server_makes_its_client_wait_for_a_stream_beyond_those_permitted() {
    let exchange = a_limited_connection()
        .with_server_limits(some_limits().build(), ONE_TWO_WAY_STREAM)
        .connect()
        .await;
    let client = exchange.client.as_ref().unwrap();
    let first = within_timeout(client.open_bi()).await.unwrap();

    let second_waits = is_pending(client.open_bi()).await;
    drop(first);
    exchange.close().await;

    assert!(second_waits);
}

#[tokio::test]
async fn a_limited_server_makes_its_client_wait_for_a_kind_of_stream_it_does_not_permit() {
    let exchange = a_limited_connection()
        .with_server_limits(some_limits().build(), ONE_TWO_WAY_STREAM)
        .connect()
        .await;

    let waits = is_pending(exchange.client.as_ref().unwrap().open_uni()).await;
    exchange.close().await;

    assert!(waits);
}

#[tokio::test]
async fn a_limited_client_makes_its_server_wait_for_a_stream_beyond_those_permitted() {
    let exchange = a_limited_connection()
        .with_client_limits(some_limits().build(), TWO_ONE_WAY_STREAMS)
        .connect()
        .await;
    let server = exchange.server.as_ref().unwrap();
    let first = within_timeout(server.open_uni()).await.unwrap();
    let second = within_timeout(server.open_uni()).await.unwrap();

    let third_waits = is_pending(server.open_uni()).await;
    drop((first, second));
    exchange.close().await;

    assert!(third_waits);
}

#[tokio::test]
async fn a_limited_client_makes_its_server_wait_for_a_kind_of_stream_it_does_not_permit() {
    let exchange = a_limited_connection()
        .with_client_limits(some_limits().build(), TWO_ONE_WAY_STREAMS)
        .connect()
        .await;

    let waits = is_pending(exchange.server.as_ref().unwrap().open_bi()).await;
    exchange.close().await;

    assert!(waits);
}

#[tokio::test]
async fn the_datagram_receive_buffer_of_a_limited_end_is_advertised_to_its_peer() {
    let limits = some_limits()
        .with_datagram_receive_buffer(A_SMALL_DATAGRAM_BUFFER_BYTES)
        .build();
    let exchange = a_limited_connection()
        .with_client_limits(limits, NO_STREAMS)
        .connect()
        .await;

    let largest = exchange.server.as_ref().unwrap().max_datagram_size();
    exchange.close().await;

    assert!(matches!(largest, Some(bytes) if (1..=A_SMALL_DATAGRAM_BUFFER_BYTES).contains(&bytes)));
}

#[tokio::test]
async fn a_silent_connection_is_closed_after_the_idle_timeout() {
    let limits = some_limits()
        .without_keep_alive()
        .with_idle_timeout(A_SHORT_IDLE_TIMEOUT)
        .build();
    let exchange = a_limited_connection()
        .with_client_limits(limits, NO_STREAMS)
        .connect()
        .await;

    let closed = within_timeout(exchange.client.as_ref().unwrap().closed()).await;
    exchange.close().await;

    assert_eq!(closed, ConnectionError::TimedOut);
}

#[tokio::test]
async fn keep_alives_hold_a_silent_connection_open_past_the_idle_timeout() {
    let limits = some_limits()
        .with_keep_alive(A_SHORTER_KEEP_ALIVE)
        .with_idle_timeout(A_SHORT_IDLE_TIMEOUT)
        .build();
    let exchange = a_limited_connection()
        .with_client_limits(limits, NO_STREAMS)
        .connect()
        .await;

    tokio::time::sleep(A_SHORT_IDLE_TIMEOUT * 3).await;
    let close_reason = exchange.client.as_ref().unwrap().close_reason();
    exchange.close().await;

    assert_eq!(close_reason, None);
}

#[tokio::test]
async fn server_limits_keep_the_settings_they_do_not_cover() {
    let mut settings = TransportConfig::default();
    settings.max_idle_timeout(Some(A_SHORT_IDLE_TIMEOUT.try_into().unwrap()));
    let limits_without_idle_timeout = some_limits().without_keep_alive().build();
    let exchange = a_limited_connection()
        .with_server_settings(settings)
        .with_server_limits(limits_without_idle_timeout, NO_STREAMS)
        .connect()
        .await;

    let closed = within_timeout(exchange.server.as_ref().unwrap().closed()).await;
    exchange.close().await;

    assert_eq!(closed, ConnectionError::TimedOut);
}

#[test]
fn server_settings_that_have_another_owner_are_refused() {
    let server = a_server_configuration();
    let another_owner = Arc::clone(&server.transport);

    let refusal = some_limits()
        .build()
        .apply_to_server(server, NO_STREAMS, A_LARGEST_MESSAGE_BYTES)
        .err();
    drop(another_owner);

    assert_eq!(
        refusal,
        Some(LimitServerError::SharedTransportConfiguration)
    );
}

#[test]
fn invalid_limits_are_not_applied_to_a_server() {
    let invalid = some_limits().with_keep_alive(Duration::ZERO).build();

    let refusal = invalid
        .apply_to_server(
            a_server_configuration(),
            NO_STREAMS,
            A_LARGEST_MESSAGE_BYTES,
        )
        .err();

    assert_eq!(
        refusal,
        Some(LimitServerError::Limits(
            ConnectionLimitsError::InvalidKeepAliveInterval
        ))
    );
}

#[test]
fn invalid_limits_are_not_applied_to_a_client() {
    let invalid = some_limits().with_keep_alive(Duration::ZERO).build();

    let refusal = invalid
        .apply_to_client(
            a_client_configuration(),
            NO_STREAMS,
            A_LARGEST_MESSAGE_BYTES,
        )
        .err();

    assert_eq!(
        refusal,
        Some(ConnectionLimitsError::InvalidKeepAliveInterval)
    );
}
