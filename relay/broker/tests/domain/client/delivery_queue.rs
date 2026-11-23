use crate::fixtures::broker::a_broker;
use crate::fixtures::client::a_client_id;
use crate::fixtures::client_connection::{
    a_broker_with_pending_delivery, a_client_connection, a_connected_client,
};
use crate::fixtures::delivery_queue::{
    ONE_MESSAGE, a_client_with_its_delivery_queue, a_numbered_message, collect_in_the_background,
    collected_payloads, queue_when_there_is_room, the_delivery_queue_of,
};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::a_payload;
use crate::fixtures::topic::a_topic_id;
use broker::domain::client::DeliveryBatchError;

const MANY_MESSAGES: u32 = 5_000;

#[test]
fn a_connection_collects_what_was_queued_for_its_client() {
    let mut queued = a_client_with_its_delivery_queue();
    queued
        .client
        .queue_for_delivery(a_message().build().into())
        .unwrap();

    let payloads = collected_payloads(&queued.deliveries);

    assert_eq!(payloads, [a_payload()]);
}

#[test]
fn a_queue_taken_before_registration_collects_what_the_broker_routes() {
    let queued = a_client_with_its_delivery_queue();
    let mut broker = a_broker().without_clients().without_messages().build();
    broker.register_client(queued.client);
    broker.subscribe(a_client_id(), a_topic_id()).unwrap();
    broker.publish(a_message().build()).unwrap();
    broker.dispatch_next_topic_message(a_topic_id()).unwrap();

    let payloads = collected_payloads(&queued.deliveries);

    assert_eq!(payloads, [a_payload()]);
}

#[test]
fn the_broker_hands_out_the_queue_of_a_connected_client() {
    let broker = a_broker_with_pending_delivery(a_client_connection());

    let deliveries = broker.delivery_queue(a_client_id());

    assert_eq!(
        deliveries.as_ref().map(collected_payloads),
        Some(vec![a_payload().to_vec()])
    );
}

#[test]
fn a_client_that_is_not_connected_has_no_delivery_queue() {
    let broker = a_broker().without_clients().without_messages().build();

    let deliveries = broker.delivery_queue(a_client_id());

    assert!(deliveries.is_none());
}

#[test]
fn a_disconnected_client_can_no_longer_collect() {
    let connection = a_client_connection();
    let mut broker = a_broker_with_pending_delivery(connection);
    let deliveries = broker.delivery_queue(a_client_id()).unwrap();
    broker.disconnect(a_client_id());

    let result = deliveries.next_batch(None, ONE_MESSAGE);

    assert!(
        matches!(result, Err(DeliveryBatchError::ClientNotConnected(id)) if id == a_client_id())
    );
}

#[test]
fn a_connection_closed_by_its_peer_can_no_longer_collect() {
    let mut queued = a_client_with_its_delivery_queue();
    queued
        .client
        .queue_for_delivery(a_message().build().into())
        .unwrap();
    queued.connection.close_from_peer();

    let result = queued.deliveries.next_batch(None, ONE_MESSAGE);

    assert!(
        matches!(result, Err(DeliveryBatchError::ClientNotConnected(id)) if id == a_client_id())
    );
}

#[test]
fn reconnecting_gives_a_new_queue_and_leaves_the_previous_one_closed() {
    let mut broker = a_broker_with_pending_delivery(a_client_connection());
    let previous = broker.delivery_queue(a_client_id()).unwrap();
    broker.disconnect(a_client_id());
    let mut replacement = a_connected_client(a_client_connection());
    replacement
        .queue_for_delivery(a_message().build().into())
        .unwrap();
    let current = the_delivery_queue_of(&replacement);
    broker.register_client(replacement);

    let previous_result = previous.next_batch(None, ONE_MESSAGE);
    let current_payloads = collected_payloads(&current);

    assert!(matches!(
        previous_result,
        Err(DeliveryBatchError::ClientNotConnected(_))
    ));
    assert_eq!(current_payloads, [a_payload()]);
}

#[test]
fn collecting_while_messages_are_queued_keeps_every_message_in_order() {
    let mut queued = a_client_with_its_delivery_queue();
    let collector = collect_in_the_background(queued.deliveries.clone(), MANY_MESSAGES as usize);

    for number in 0..MANY_MESSAGES {
        queue_when_there_is_room(&mut queued.client, a_numbered_message(number));
    }
    let collected = collector.join().expect("the collector finished");

    assert_eq!(collected, (0..MANY_MESSAGES).collect::<Vec<_>>());
}
