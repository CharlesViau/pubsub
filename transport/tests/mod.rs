mod fixtures;
mod tls;

use fixtures::*;
use transport::quic::ConnectionError;

#[tokio::test]
async fn cancelling_a_partial_prefix_read_preserves_progress_for_the_next_read() {
    let frame = an_encoded_delivery();
    let prefix_split = FRAME_PREFIX_BYTES - 1;
    let mut exchange = a_partial_frame_exchange(&frame).await;

    exchange
        .cancel_read_after(&frame[INITIAL_FRAGMENT_BYTES..prefix_split])
        .await;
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
