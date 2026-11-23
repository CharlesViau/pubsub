use crate::quic::client_connection::QuicClientConnection;
use broker::{
    Broker, BrokerCommand, BrokerHandle, BrokerTask, Client, ClientId, ClientRole, DispatchReport,
    Message, Reliability, TokioCommandInbox, TopicId, channel,
};
use broker_fixtures::client_connection::an_open_connection;
use communication::quic;
use std::future::{Future, poll_fn};
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

const SERVER_NAME: &str = "localhost";

pub fn a_client_id() -> ClientId {
    ClientId(1)
}

pub fn a_full_client_id() -> ClientId {
    ClientId(2)
}

pub fn an_unsubscribed_client_id() -> ClientId {
    ClientId(3)
}

pub fn a_topic_id() -> TopicId {
    TopicId(1)
}

pub fn a_message() -> Message {
    Message {
        sender: None,
        wire_frame: Default::default(),
        topic_id: a_topic_id(),
        reliability: Reliability::Reliable,
        payload: b"first".to_vec(),
    }
}

pub fn another_message() -> Message {
    Message {
        payload: b"second".to_vec(),
        ..a_message()
    }
}

pub fn an_unreliable_message() -> Message {
    Message {
        reliability: Reliability::Unreliable,
        ..a_message()
    }
}

pub fn capacity_for_one() -> NonZeroUsize {
    NonZeroUsize::new(1).unwrap()
}

pub fn capacity_for_two() -> NonZeroUsize {
    NonZeroUsize::new(2).unwrap()
}

pub fn a_paused_broker() -> PausedBrokerBuilder {
    PausedBrokerBuilder {
        connection: None,
        full_mailbox: false,
    }
}

pub struct PausedBrokerBuilder {
    connection: Option<Arc<QuicClientConnection>>,
    full_mailbox: bool,
}

impl PausedBrokerBuilder {
    pub fn with_connection(mut self, connection: &ConnectionPair) -> Self {
        self.connection = Some(connection.attachment.clone());
        self
    }

    pub fn with_full_mailbox(mut self) -> Self {
        self.full_mailbox = true;
        self
    }

    pub fn build(self) -> (BrokerHandle, BrokerTask<TokioCommandInbox>) {
        let mut broker = a_delivery_broker();
        if let Some(connection) = self.connection {
            broker.register_client(Client::new_with_connection(
                a_client_id(),
                ClientRole::Service,
                capacity_for_two().get(),
                connection,
            ));
        } else {
            broker.connect_with_role(
                a_client_id(),
                ClientRole::Service,
                capacity_for_two().get(),
                an_open_connection(),
            );
        }
        broker.subscribe(a_client_id(), a_topic_id()).unwrap();
        if self.full_mailbox {
            for message in [a_message(), another_message()] {
                dispatch(&mut broker, message);
            }
        }
        let (handle, inbox) = channel(capacity_for_one());
        (handle, BrokerTask::new(broker, inbox))
    }
}

pub fn a_delivery_broker() -> Broker {
    let mut broker = Broker::default();
    broker.register_topic(a_topic_id(), capacity_for_two().get());
    broker
}

pub async fn a_broker_with_recipients(
    queued: &ConnectionPair,
    full: &ConnectionPair,
    unsubscribed: &ConnectionPair,
) -> Broker {
    let mut broker = a_delivery_broker();
    full.subscribe(&mut broker, a_full_client_id(), capacity_for_one());
    dispatch(&mut broker, a_message());
    complete(full.delivery_ready()).await;
    queued.subscribe(&mut broker, a_client_id(), capacity_for_two());
    assert!(unsubscribed.register(&mut broker, an_unsubscribed_client_id(), capacity_for_two()));
    broker
}

pub fn dispatch(broker: &mut Broker, message: Message) -> DispatchReport {
    broker.publish(message).unwrap();
    broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap()
}

pub async fn a_connection_pair() -> ConnectionPair {
    a_connection_pair_with_transport(quic::TransportConfig::default()).await
}

pub async fn a_connection_pair_without_delivery_credit() -> ConnectionPair {
    let mut transport = quic::TransportConfig::default();
    transport.max_concurrent_uni_streams(0_u8.into());
    a_connection_pair_with_transport(transport).await
}

async fn a_connection_pair_with_transport(transport: quic::TransportConfig) -> ConnectionPair {
    let (server_endpoint, client_endpoint) = trusted_endpoints(transport);
    let connecting = client_endpoint
        .connect(server_endpoint.local_addr().unwrap(), SERVER_NAME)
        .unwrap();
    let (client, server) = complete(async {
        tokio::join!(connecting, async {
            server_endpoint.accept().await.unwrap().await
        })
    })
    .await;
    let client = client.unwrap();
    let server =
        quic::QuicConnection::new(server.unwrap(), communication::MessageLimits::default());
    ConnectionPair {
        attachment: Arc::new(QuicClientConnection::new(server.clone())),
        server,
        client: quic::QuicConnection::new(client.clone(), communication::MessageLimits::default()),
        raw_client: client,
        server_endpoint,
        client_endpoint,
    }
}

fn trusted_endpoints(transport: quic::TransportConfig) -> (quic::Endpoint, quic::Endpoint) {
    let identity = tls_fixtures::SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let certificate = identity.certificate;
    let tls =
        quic::tls::server_config_from_pem(certificate.as_bytes(), identity.private_key.as_bytes())
            .unwrap();
    let server = quic::Endpoint::server(tls, loopback_address()).unwrap();
    let mut client = quic::Endpoint::client(loopback_address()).unwrap();
    let mut client_config = quic::tls::client_config_from_pem(certificate.as_bytes()).unwrap();
    client_config.transport_config(Arc::new(transport));
    client.set_default_client_config(client_config);
    (server, client)
}

pub struct ConnectionPair {
    pub server: quic::QuicConnection,
    pub client: quic::QuicConnection,
    raw_client: quic::Connection,
    attachment: Arc<QuicClientConnection>,
    server_endpoint: quic::Endpoint,
    client_endpoint: quic::Endpoint,
}

impl ConnectionPair {
    pub fn delivery_connection(&self) -> Arc<QuicClientConnection> {
        self.attachment.clone()
    }

    pub fn allow_one_delivery_stream(&self) {
        self.raw_client.set_max_concurrent_uni_streams(1_u8.into());
    }

    pub async fn open_request_stream(&self) -> (quic::SendStream, quic::RecvStream) {
        complete(self.raw_client.open_bi()).await.unwrap()
    }

    pub fn connected_client(&self, client_id: ClientId, capacity: NonZeroUsize) -> Client {
        Client::new_with_connection(
            client_id,
            ClientRole::Service,
            capacity.get(),
            self.attachment.clone(),
        )
    }

    pub fn register(
        &self,
        broker: &mut Broker,
        client_id: ClientId,
        capacity: NonZeroUsize,
    ) -> bool {
        broker.register_client(self.connected_client(client_id, capacity))
    }

    pub fn subscribe(&self, broker: &mut Broker, client_id: ClientId, capacity: NonZeroUsize) {
        assert!(self.register(broker, client_id, capacity));
        broker.subscribe(client_id, a_topic_id()).unwrap();
    }

    pub fn delivery_ready(&self) -> impl Future<Output = ()> + '_ {
        self.attachment.delivery_ready()
    }

    pub async fn close(self) {
        self.server_endpoint
            .close(0_u32.into(), b"fixture finished");
        self.client_endpoint
            .close(0_u32.into(), b"fixture finished");
        complete(async {
            tokio::join!(
                self.server_endpoint.wait_idle(),
                self.client_endpoint.wait_idle()
            )
        })
        .await;
    }
}

fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn is_ready(operation: impl Future) -> bool {
    let mut operation = pin!(operation);
    poll_fn(|context| Poll::Ready(operation.as_mut().poll(context).is_ready())).await
}

pub async fn request<C: BrokerCommand>(handle: &BrokerHandle, command: C) -> C::Output {
    let reply = complete(handle.send(command))
        .await
        .unwrap_or_else(|_| panic!("the fixture broker accepts commands"));
    complete(reply).await.expect("the fixture broker replies")
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), operation)
        .await
        .expect("the fixture operation completed")
}
