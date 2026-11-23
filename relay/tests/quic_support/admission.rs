#[path = "../fixtures/quic_admission.rs"]
mod fixtures;

use fixtures::a_listener_with_a_finished_client;

#[tokio::test]
async fn a_finished_client_does_not_refuse_its_replacement_at_capacity() {
    let mut listener = a_listener_with_a_finished_client().await;

    let connection = listener.connect_replacement().await;
    listener.shutdown().await;

    assert!(connection.is_ok());
}
