use crate::quic::ClientError;
use crate::quic::delivery_encoding_cache::DeliveryEncodingCache;
use crate::quic::support_tests::fixtures::{
    a_client_id, a_connection_pair, a_connection_pair_without_delivery_credit, a_delivery_broker,
    a_message, another_message, capacity_for_one, capacity_for_two, complete, dispatch, is_ready,
};
use broker::{Broker, CommandInbox, Message, TokioCommandInbox, channel};
use communication::MessageLimits;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;

pub async fn observe_an_idle_delivery_loop() -> (bool, bool) {
    let connection = a_connection_pair().await;
    let adapter = connection.delivery_connection();
    let (handle, mut inbox) = channel(capacity_for_one());
    let observed = {
        let mut delivery = pin!(adapter.deliver_messages(
            &handle,
            a_client_id(),
            a_delivery_cache(),
            capacity_for_one(),
            std::num::NonZeroUsize::MIN,
        ));
        let finished = is_ready(delivery.as_mut()).await;
        let requested_batch = is_ready(inbox.receive()).await;
        (finished, requested_batch)
    };
    connection.close().await;
    observed
}

pub async fn deliver_across_reserved_and_idle_phases() -> (bool, Vec<Vec<u8>>) {
    let connection = a_connection_pair_without_delivery_credit().await;
    let adapter = connection.delivery_connection();
    let (handle, mut inbox) = channel(capacity_for_one());
    let mut broker = a_delivery_broker();
    connection.subscribe(&mut broker, a_client_id(), capacity_for_two());
    let mut receiver = connection.client.delivery_receiver();
    let observed = {
        let mut delivery = pin!(adapter.deliver_messages(
            &handle,
            a_client_id(),
            a_delivery_cache(),
            capacity_for_one(),
            std::num::NonZeroUsize::MIN,
        ));
        dispatch(&mut broker, a_message());
        execute_next_request(delivery.as_mut(), &mut inbox, &mut broker).await;
        let blocked = !is_ready(delivery.as_mut()).await;
        dispatch(&mut broker, another_message());
        connection.allow_one_delivery_stream();
        execute_next_request(delivery.as_mut(), &mut inbox, &mut broker).await;
        execute_next_request(delivery.as_mut(), &mut inbox, &mut broker).await;
        let first = receive_payload(&mut receiver).await;
        let second = receive_payload(&mut receiver).await;
        let idle = !is_ready(delivery.as_mut()).await;
        dispatch(
            &mut broker,
            Message {
                payload: b"third".to_vec(),
                ..a_message()
            },
        );
        execute_next_request(delivery.as_mut(), &mut inbox, &mut broker).await;
        execute_next_request(delivery.as_mut(), &mut inbox, &mut broker).await;
        let third = receive_payload(&mut receiver).await;
        (blocked && idle, vec![first, second, third])
    };
    connection.close().await;
    observed
}

fn a_delivery_cache() -> Arc<DeliveryEncodingCache> {
    Arc::new(DeliveryEncodingCache::new(
        MessageLimits::default(),
        capacity_for_two(),
    ))
}

async fn execute_next_request(
    delivery: Pin<&mut impl Future<Output = Result<(), ClientError>>>,
    inbox: &mut TokioCommandInbox,
    broker: &mut Broker,
) {
    let command = complete(async {
        tokio::select! {
            result = delivery => panic!("delivery finished before its next request: {result:?}"),
            command = inbox.receive() => command.expect("delivery can submit its request"),
        }
    })
    .await;
    command.execute(broker);
}

async fn receive_payload(receiver: &mut communication::quic::DeliveryReceiver) -> Vec<u8> {
    complete(receiver.receive()).await.unwrap().payload.to_vec()
}
