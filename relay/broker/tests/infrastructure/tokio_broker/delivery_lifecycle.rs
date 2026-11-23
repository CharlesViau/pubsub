use crate::fixtures::broker_request::within_timeout;
use crate::fixtures::client::a_client_id;
use crate::fixtures::delivery_lifecycle::a_delivery_channel;
use broker::domain::client::{ClientConnection, ClientDisconnectReason, DeliveryBatchError};

#[tokio::test]
async fn abandoning_a_batch_reply_before_execution_closes_its_connection() {
    let mut channel = a_delivery_channel();
    let reply = channel.request_batch();
    drop(reply);

    channel.execute_next().await;
    let next = channel.next_batch();

    assert!(
        matches!(next, Err(DeliveryBatchError::ClientNotConnected(id))
        if id == a_client_id()
            && channel.connection.close_reasons() == [ClientDisconnectReason::ResynchronizationRequired])
    );
}

#[tokio::test]
async fn abandoning_an_already_sent_batch_reply_closes_its_connection() {
    let mut channel = a_delivery_channel();
    let reply = channel.request_batch();
    channel.execute_next().await;

    drop(reply);

    assert_eq!(
        (
            channel.connection.is_open(),
            channel.connection.close_reasons()
        ),
        (
            false,
            vec![ClientDisconnectReason::ResynchronizationRequired]
        ),
    );
}

#[tokio::test]
async fn abandoning_a_received_receipt_closes_even_when_its_messages_are_retained() {
    let mut channel = a_delivery_channel();
    let reply = channel.request_batch();
    channel.execute_next().await;
    let batch = within_timeout(reply).await.unwrap().unwrap().unwrap();
    let (messages, receipt) = batch.into_parts();

    drop(receipt);

    assert_eq!(
        (
            messages.len(),
            channel.connection.is_open(),
            channel.connection.close_reasons()
        ),
        (
            1,
            false,
            vec![ClientDisconnectReason::ResynchronizationRequired]
        ),
    );
}
