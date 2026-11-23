#[path = "../fixtures/quic_delivery.rs"]
mod fixtures;

use fixtures::{deliver_across_reserved_and_idle_phases, observe_an_idle_delivery_loop};

#[tokio::test]
async fn an_idle_delivery_loop_waits_without_requesting_an_empty_batch() {
    let (finished, requested_batch) = observe_an_idle_delivery_loop().await;

    assert_eq!((finished, requested_batch), (false, false));
}

#[tokio::test]
async fn delivery_continues_for_messages_queued_during_a_reservation_and_after_idle() {
    let observed = deliver_across_reserved_and_idle_phases().await;

    assert_eq!(
        observed,
        (
            true,
            vec![b"first".to_vec(), b"second".to_vec(), b"third".to_vec()]
        )
    );
}
