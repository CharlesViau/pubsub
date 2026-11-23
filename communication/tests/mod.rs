mod connection;
mod fixtures;
mod reading;
mod requests;
mod tls;

use crate::quic::ConnectionError;
use fixtures::*;

#[tokio::test]
async fn starting_a_frame_returns_after_its_first_bytes_and_preserves_them_for_reading() {
    let frame = an_encoded_delivery();
    let mut exchange = a_partial_frame_exchange(&frame).await;

    let started = exchange.start_frame().await;
    let received = exchange
        .complete_frame(&frame[INITIAL_FRAGMENT_BYTES..])
        .await;
    let next_started = exchange.start_frame().await;
    exchange.close().await;

    assert!(started);
    assert_eq!(received, frame);
    assert!(!next_started);
}

#[tokio::test]
async fn cancelling_a_partial_prefix_read_preserves_progress_for_the_next_read() {
    let frame = an_encoded_delivery();
    let prefix_split = COMPACT_PREFIX_BYTES - 1;
    let mut exchange = a_partial_frame_exchange(&frame).await;

    exchange.cancel_pending_read().await;
    let received = exchange.complete_frame(&frame[prefix_split..]).await;
    let finished = exchange.is_finished().await;
    exchange.close().await;

    assert_eq!(received, frame);
    assert!(finished);
}

#[tokio::test]
async fn cancelling_a_partial_body_read_preserves_progress_for_the_next_read() {
    let frame = an_encoded_delivery();
    let body_split = frame.len() - 1;
    let mut exchange = a_partial_frame_exchange(&frame).await;

    exchange
        .cancel_read_after(&frame[INITIAL_FRAGMENT_BYTES..body_split])
        .await;
    let received = exchange.complete_frame(&frame[body_split..]).await;
    let finished = exchange.is_finished().await;
    exchange.close().await;

    assert_eq!(received, frame);
    assert!(finished);
}

#[tokio::test]
async fn cancelling_a_partial_reliable_write_closes_the_peer_connection() {
    let frame = an_encoded_delivery();
    let mut exchange = a_stalled_sender_exchange().await;

    let received = exchange
        .cancel_after_first_received_byte(frame.clone().into())
        .await;
    let reason = exchange.peer_closed().await;
    exchange.close().await;

    assert_eq!(received, frame[..INITIAL_FRAGMENT_BYTES]);
    assert!(matches!(reason, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn a_failed_write_preserves_the_existing_peer_close_reason() {
    let mut exchange = a_sender_with_a_closed_peer().await;

    let result = exchange.send(an_encoded_delivery().into()).await;
    let reason = exchange.sender_close_reason();
    exchange.close().await;

    assert!(result.is_err());
    assert!(
        matches!(reason, Some(ConnectionError::ApplicationClosed(error))
        if error.error_code == PEER_CLOSE_CODE.into() && error.reason.as_ref() == PEER_CLOSE_REASON)
    );
}
mod config;
