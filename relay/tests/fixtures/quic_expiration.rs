use super::fixtures::a_client_acceptor;
use crate::quic::ClientError;
use crate::quic::acceptor::ClientAcceptor;
use crate::quic::client_connection::QuicClientConnection;
use crate::quic::support_tests::fixtures::{
    a_client_id, a_connection_pair_without_delivery_credit, a_delivery_broker, a_message,
    a_topic_id, capacity_for_one, capacity_for_two, complete, dispatch, is_ready,
};
use broker::{Broker, Client, DeliveryBatchError, channel};
use broker_fixtures::authentication::an_authenticated_identity;
use communication::quic::ConnectionError;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

const DELIVERY_LIFETIME: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct ExpiredDelivery {
    pub batch_was_pending: bool,
    pub error: ClientError,
    pub peer_closed: ConnectionError,
}

pub async fn expire_a_reserved_delivery() -> ExpiredDelivery {
    let pair = a_connection_pair_without_delivery_credit().await;
    let connection = Arc::new(QuicClientConnection::new(pair.server.clone()));
    let mut broker = a_broker_with_a_queued_delivery(connection.clone());
    let (handle, _inbox) = channel(capacity_for_one());
    let acceptor = a_client_acceptor(handle);

    let (batch_was_pending, error) = expire_delivery(&acceptor, &connection, &mut broker).await;
    let peer_closed = complete(pair.client.closed()).await;
    broker.disconnect(a_client_id());
    pair.close().await;

    ExpiredDelivery {
        batch_was_pending,
        error,
        peer_closed,
    }
}

fn a_broker_with_a_queued_delivery(connection: Arc<QuicClientConnection>) -> Broker {
    let mut broker = a_delivery_broker();
    assert!(
        broker.register_client(Client::new_authenticated_with_connection(
            a_client_id(),
            an_authenticated_identity(),
            capacity_for_two().get(),
            connection,
        ))
    );
    broker.subscribe(a_client_id(), a_topic_id()).unwrap();
    dispatch(&mut broker, a_message());
    broker
}

async fn expire_delivery(
    acceptor: &ClientAcceptor,
    connection: &Arc<QuicClientConnection>,
    broker: &mut Broker,
) -> (bool, ClientError) {
    let mut serving = pin!(acceptor.serve_until_expiration(
        connection,
        a_client_id(),
        crate::quic::acceptor::AdmittedClient {
            requests: None,
            session: Some(crate::quic::acceptor::PlayerSession {
                identity: an_authenticated_identity(),
                expires: Instant::now() + DELIVERY_LIFETIME,
            }),
            deliveries: broker.delivery_queue(a_client_id()).unwrap(),
        },
    ));
    let waiting_for_batch = !is_ready(&mut serving).await;
    let waiting_for_delivery = !is_ready(&mut serving).await;
    let reserved = matches!(
        broker.next_delivery_batch(a_client_id(), None, capacity_for_one()),
        Err(DeliveryBatchError::InvalidReceipt(_))
    );
    let error = complete(serving).await.unwrap_err();
    (waiting_for_batch && waiting_for_delivery && reserved, error)
}
