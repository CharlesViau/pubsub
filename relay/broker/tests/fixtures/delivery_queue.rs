//! A client's delivery queue as its connection uses it: the handle is taken
//! from the client before the broker owns it, then collected from directly.

use super::client_connection::{RecordingConnection, a_client_connection, a_connected_client};
use super::message_builder::a_message;
use broker::domain::client::{Client, DeliveryQueue, QueueDeliveryError};
use broker::domain::message::Message;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub const ONE_MESSAGE: NonZeroUsize = NonZeroUsize::MIN;
const A_FULL_BATCH: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const PATIENCE: Duration = Duration::from_secs(10);

pub struct QueuedClient {
    pub connection: Arc<RecordingConnection>,
    pub client: Client,
    pub deliveries: DeliveryQueue,
}

pub fn a_client_with_its_delivery_queue() -> QueuedClient {
    let connection = a_client_connection();
    let client = a_connected_client(connection.clone());
    let deliveries = the_delivery_queue_of(&client);
    QueuedClient {
        connection,
        client,
        deliveries,
    }
}

pub fn the_delivery_queue_of(client: &Client) -> DeliveryQueue {
    client
        .deliveries()
        .expect("a connected client has a delivery queue")
}

/// Collects one batch the way a connection does and returns its payloads.
pub fn collected_payloads(deliveries: &DeliveryQueue) -> Vec<Vec<u8>> {
    let Some(batch) = deliveries.next_batch(None, A_FULL_BATCH).unwrap() else {
        return Vec::new();
    };
    let (messages, receipt) = batch.into_parts();
    let payloads = messages
        .iter()
        .map(|message| message.payload().to_vec())
        .collect();
    deliveries.next_batch(Some(receipt), ONE_MESSAGE).unwrap();
    payloads
}

pub fn a_numbered_message(number: u32) -> Arc<Message> {
    Arc::new(a_message().with_payload(&number.to_be_bytes()).build())
}

/// Queues a message as the broker does, waiting for the collector whenever
/// the mailbox is full.
pub fn queue_when_there_is_room(client: &mut Client, mut message: Arc<Message>) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        match client.queue_for_delivery(message) {
            Ok(()) => return,
            Err(QueueDeliveryError::MailboxFull(returned)) => message = returned,
            Err(QueueDeliveryError::ClientNotConnected(_)) => {
                panic!("the client was disconnected while messages were queued")
            }
        }
        assert!(
            Instant::now() < deadline,
            "the collector stopped collecting"
        );
        thread::yield_now();
    }
}

/// Collects numbered messages on another thread, as a connection does while
/// the broker keeps routing, and returns the numbers in arrival order.
pub fn collect_in_the_background(deliveries: DeliveryQueue, count: usize) -> JoinHandle<Vec<u32>> {
    thread::spawn(move || {
        let deadline = Instant::now() + PATIENCE;
        let mut numbers = Vec::with_capacity(count);
        let mut completed = None;
        while numbers.len() < count {
            let Some(batch) = deliveries
                .next_batch(completed.take(), A_FULL_BATCH)
                .unwrap()
            else {
                assert!(Instant::now() < deadline, "the messages never arrived");
                thread::yield_now();
                continue;
            };
            let (messages, receipt) = batch.into_parts();
            numbers.extend(messages.iter().map(|message| number_of(message)));
            completed = Some(receipt);
        }
        deliveries.next_batch(completed, ONE_MESSAGE).unwrap();
        numbers
    })
}

fn number_of(message: &Message) -> u32 {
    u32::from_be_bytes(
        message
            .payload()
            .try_into()
            .expect("a numbered message carries four bytes"),
    )
}
