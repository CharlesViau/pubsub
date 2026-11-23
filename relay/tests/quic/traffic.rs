use crate::fixtures::quic::a_quic_exchange;
use crate::fixtures::request_handler::a_publish_request;
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;

#[tokio::test]
async fn a_captured_server_connection_counts_its_outbound_quic_traffic() {
    let mut exchange = a_quic_exchange().build().await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    let observer = exchange.observe_traffic().await;
    let before = observer.snapshot();

    exchange.peer.request(&a_publish_request().build()).await;
    let delivery = exchange.peer.delivery().await;
    let after = observer.snapshot();
    exchange.shutdown().await;

    assert_eq!(after.connections, 1);
    assert!(before.udp_bytes_sent > 0);
    assert!(after.udp_bytes_sent >= before.udp_bytes_sent + delivery.len() as u64);
    assert!(after.udp_datagrams_sent > before.udp_datagrams_sent);
}
