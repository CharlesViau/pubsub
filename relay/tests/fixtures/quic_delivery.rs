use crate::quic::ClientError;
use crate::quic::delivery_encoding_cache::DeliveryEncodingCache;
use crate::quic::support_tests::fixtures::{
    a_client_id, a_connection_pair, a_connection_pair_without_delivery_credit, a_delivery_broker,
    a_message, another_message, capacity_for_one, capacity_for_two, complete, dispatch, is_ready,
};
use broker::{Broker, DeliveryBatchError, DeliveryQueue, Message};
use communication::MessageLimits;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::Arc;

/// Runs the delivery loop for a client that has nothing waiting and reports
/// whether the loop finished and whether it took anything from the queue.
pub async fn observe_an_idle_delivery_loop() -> (bool, bool) {
    let connection = a_connection_pair().await;
    let adapter = connection.delivery_connection();
    let mut broker = a_delivery_broker();
    connection.subscribe(&mut broker, a_client_id(), capacity_for_two());
    let observed = {
        let mut delivery = pin!(adapter.deliver_messages(
            a_delivery_queue(&broker),
            a_delivery_cache(),
            capacity_for_one(),
            NonZeroUsize::MIN,
        ));
        let finished = is_ready(delivery.as_mut()).await;
        (finished, a_batch_is_out_for_delivery(&mut broker))
    };
    connection.close().await;
    observed
}

pub async fn deliver_across_reserved_and_idle_phases() -> (bool, Vec<Vec<u8>>) {
    let connection = a_connection_pair_without_delivery_credit().await;
    let adapter = connection.delivery_connection();
    let mut broker = a_delivery_broker();
    connection.subscribe(&mut broker, a_client_id(), capacity_for_two());
    let mut receiver = connection.client.delivery_receiver();
    let observed = {
        let mut delivery = pin!(adapter.deliver_messages(
            a_delivery_queue(&broker),
            a_delivery_cache(),
            capacity_for_one(),
            NonZeroUsize::MIN,
        ));
        dispatch(&mut broker, a_message());
        let blocked = !is_ready(delivery.as_mut()).await;
        dispatch(&mut broker, another_message());
        connection.allow_one_delivery_stream();
        let first = receive_while_delivering(delivery.as_mut(), &mut receiver).await;
        let second = receive_while_delivering(delivery.as_mut(), &mut receiver).await;
        let idle = !is_ready(delivery.as_mut()).await;
        dispatch(
            &mut broker,
            Message {
                payload: b"third".to_vec(),
                ..a_message()
            },
        );
        let third = receive_while_delivering(delivery.as_mut(), &mut receiver).await;
        (blocked && idle, vec![first, second, third])
    };
    connection.close().await;
    observed
}

/// The queue the delivery loop collects from, exactly as the relay obtains it.
fn a_delivery_queue(broker: &Broker) -> DeliveryQueue {
    broker
        .delivery_queue(a_client_id())
        .expect("the subscribed client is connected")
}

/// Whether the loop has taken a batch that it has not yet confirmed as sent.
/// Only meaningful while nothing else is waiting in the queue.
fn a_batch_is_out_for_delivery(broker: &mut Broker) -> bool {
    matches!(
        broker.next_delivery_batch(a_client_id(), None, capacity_for_one()),
        Err(DeliveryBatchError::InvalidReceipt(_))
    )
}

fn a_delivery_cache() -> Arc<DeliveryEncodingCache> {
    Arc::new(DeliveryEncodingCache::new(
        MessageLimits::default(),
        capacity_for_two(),
    ))
}

/// Lets the delivery loop run until the client receives its next message.
async fn receive_while_delivering(
    delivery: Pin<&mut impl Future<Output = Result<(), ClientError>>>,
    receiver: &mut communication::quic::DeliveryReceiver,
) -> Vec<u8> {
    complete(async {
        tokio::select! {
            result = delivery => panic!("delivery finished before the message arrived: {result:?}"),
            received = receiver.receive() => received.unwrap().payload.to_vec(),
        }
    })
    .await
}
