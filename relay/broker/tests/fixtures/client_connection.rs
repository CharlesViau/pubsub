#[path = "../../../../tests/broker-fixtures/src/client_connection.rs"]
mod open_connection;
pub use open_connection::an_open_connection;

use super::broker::a_broker;
use super::client::a_client_id;
use super::message_builder::a_message;
use super::topic::capacity_for_two_messages;
use broker::Broker;
use broker::domain::client::{
    Client, ClientConnection, ClientDisconnectReason, ClientRole, ClientTraffic, DeliveryReceipt,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub fn a_client_connection() -> Arc<RecordingConnection> {
    Arc::new(RecordingConnection::default())
}

pub fn a_connected_client(connection: Arc<dyn ClientConnection>) -> Client {
    Client::new_with_connection(
        a_client_id(),
        ClientRole::Player,
        capacity_for_two_messages(),
        connection,
    )
}

pub fn a_client_with_pending_delivery(connection: Arc<dyn ClientConnection>) -> Client {
    let mut client = a_connected_client(connection);
    client
        .queue_for_delivery(a_message().build().into())
        .unwrap();
    client
}

pub fn a_client_with_reserved_delivery(
    connection: Arc<dyn ClientConnection>,
) -> (Client, DeliveryReceipt) {
    let mut client = a_client_with_pending_delivery(connection);
    let batch = client
        .next_delivery_batch(None, NonZeroUsize::MIN)
        .unwrap()
        .unwrap();
    let (_, receipt) = batch.into_parts();
    (client, receipt)
}

pub fn a_broker_with_connected_service(connection: Arc<dyn ClientConnection>) -> Broker {
    a_broker_with_registered_client(Client::new_with_connection(
        a_client_id(),
        ClientRole::Service,
        capacity_for_two_messages(),
        connection,
    ))
}

pub fn a_broker_with_pending_delivery(connection: Arc<dyn ClientConnection>) -> Broker {
    a_broker_with_registered_client(a_client_with_pending_delivery(connection))
}

fn a_broker_with_registered_client(client: Client) -> Broker {
    let mut broker = a_broker().without_clients().without_messages().build();
    assert!(broker.register_client(client));
    broker
}

#[derive(Default)]
pub struct RecordingConnection {
    closed: AtomicBool,
    requests: AtomicUsize,
    closes: Mutex<Vec<ClientDisconnectReason>>,
}

impl RecordingConnection {
    pub fn close_from_peer(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }

    pub fn delivery_requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    pub fn close_reasons(&self) -> Vec<ClientDisconnectReason> {
        self.closes.lock().unwrap().clone()
    }
}

impl ClientConnection for RecordingConnection {
    fn is_open(&self) -> bool {
        !self.closed.load(Ordering::Relaxed)
    }

    fn request_delivery(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    fn close(&self, reason: ClientDisconnectReason) {
        self.close_from_peer();
        self.closes.lock().unwrap().push(reason);
    }

    fn traffic(&self) -> ClientTraffic {
        ClientTraffic::default()
    }
}
