use crate::tests::fixtures::datagrams::*;
use crate::tests::fixtures::*;

#[tokio::test]
async fn each_received_datagram_preserves_its_own_message_boundary() {
    let host = a_connection_host().build();
    let exchange = host.connect().await;
    send_datagrams(&exchange.server).await;

    let mut received = vec![
        within_timeout(exchange.client.read_datagram())
            .await
            .unwrap()
            .to_vec(),
        within_timeout(exchange.client.read_datagram())
            .await
            .unwrap()
            .to_vec(),
    ];
    received.sort();
    host.close().await;

    assert_eq!(received, expected_datagrams());
}

#[tokio::test]
async fn cancelling_a_pending_datagram_read_does_not_consume_a_future_datagram() {
    let host = a_connection_host().build();
    let exchange = host.connect().await;

    cancel_pending_datagram_read(&exchange.client).await;
    send_one_datagram(&exchange.server).await;
    let received = within_timeout(exchange.client.read_datagram())
        .await
        .unwrap();
    host.close().await;

    assert_eq!(received.as_ref(), FIRST_DATAGRAM);
}
