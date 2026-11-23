use super::tls::trusted_tls;
use super::{QuicPeer, loopback_address, within_timeout};
use crate::fixtures::authentication::{ACCESS_TOKEN, TestAuthenticationGateway};
use crate::fixtures::payload::another_payload;
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;
use crate::fixtures::request_handler::{a_publish_request, an_opaque_payload};
use crate::fixtures::topic::{a_topic_id, another_topic_id, capacity_for_two_messages};
use crate::{QuicServer, QuicServerConfig, QuicServerError, TopicConfig};
use authentication::AuthenticationGateway;
use broker::Broker;
use communication::quic::{ClientConfig, ConnectionError, TransportConfig};
use protocol::Reliability;
use std::num::NonZeroUsize;
use std::sync::Arc;

const COMMAND_CAPACITY: usize = 16;
const MAX_CONNECTIONS: usize = 4;
const ENCODED_DELIVERY_CACHE_CAPACITY: usize = 16;

pub fn a_quic_exchange() -> QuicExchangeBuilder {
    QuicExchangeBuilder {
        config: QuicServerConfig {
            limits: Default::default(),
            authentication: None,
            delivery_batch_size: std::num::NonZeroUsize::new(crate::DEFAULT_DELIVERY_BATCH_SIZE)
                .unwrap(),
            connection_limits: Default::default(),
            request_timeouts: Default::default(),
            command_capacity: NonZeroUsize::new(COMMAND_CAPACITY).unwrap(),
            client_mailbox_capacity: NonZeroUsize::new(capacity_for_two_messages()).unwrap(),
            max_connections: NonZeroUsize::new(MAX_CONNECTIONS).unwrap(),
            encoded_delivery_capacity: NonZeroUsize::new(ENCODED_DELIVERY_CACHE_CAPACITY).unwrap(),
            message_limits: communication::MessageLimits::default(),
            topics: [a_topic_id(), another_topic_id()]
                .map(|topic_id| TopicConfig {
                    topic_id,
                    max_pending_messages: NonZeroUsize::new(capacity_for_two_messages()).unwrap(),
                })
                .into(),
        },
        client_transport: TransportConfig::default(),
        player_connection: false,
        authenticate_player: false,
    }
}

pub async fn a_quic_exchange_with_queued_mixed_deliveries() -> QuicExchange {
    let publications = [
        a_publish_request().build(),
        a_publish_request().with_payload(another_payload()).build(),
        a_publish_request()
            .with_reliability(Reliability::Unreliable)
            .with_payload(an_opaque_payload())
            .build(),
        a_publish_request().build(),
        a_publish_request().with_payload(another_payload()).build(),
    ];
    let mut builder = a_quic_exchange().without_delivery_stream_credit();
    builder.config.client_mailbox_capacity = NonZeroUsize::new(publications.len()).unwrap();
    let mut exchange = builder.build().await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    for publication in publications {
        exchange.peer.request(&publication).await;
    }
    exchange
}

pub struct QuicExchangeBuilder {
    config: QuicServerConfig,
    client_transport: TransportConfig,
    player_connection: bool,
    authenticate_player: bool,
}

impl QuicExchangeBuilder {
    pub fn with_player_connection(mut self) -> Self {
        self.player_connection = true;
        self.authenticate_player = true;
        self.config.authentication = Some(Arc::new(TestAuthenticationGateway::default()));
        self
    }

    pub fn with_unauthenticated_player(mut self) -> Self {
        self.player_connection = true;
        self.authenticate_player = false;
        self.config.authentication = Some(Arc::new(TestAuthenticationGateway::default()));
        self
    }

    pub fn with_authentication(mut self, gateway: Arc<dyn AuthenticationGateway>) -> Self {
        self.config.authentication = Some(gateway);
        self
    }

    pub fn without_authentication(mut self) -> Self {
        self.config.authentication = None;
        self
    }

    pub fn with_request_timeouts(mut self, timeouts: crate::RequestTimeouts) -> Self {
        self.config.request_timeouts = timeouts;
        self
    }

    pub fn without_datagrams(mut self) -> Self {
        self.client_transport.datagram_receive_buffer_size(None);
        self
    }

    pub fn with_datagram_receive_buffer_bytes(mut self, capacity: usize) -> Self {
        self.client_transport
            .datagram_receive_buffer_size(Some(capacity));
        self
    }

    pub fn without_delivery_stream_credit(mut self) -> Self {
        self.client_transport
            .max_concurrent_uni_streams(0_u8.into());
        self
    }

    pub fn without_response_credit(mut self) -> Self {
        self.client_transport.stream_receive_window(0_u32.into());
        self
    }

    pub fn with_single_connection(mut self) -> Self {
        self.config.max_connections = NonZeroUsize::MIN;
        self
    }

    pub fn with_single_message_mailboxes(mut self) -> Self {
        self.config.client_mailbox_capacity = NonZeroUsize::MIN;
        self
    }

    pub async fn build(self) -> QuicExchange {
        let mut tls = trusted_tls(!self.player_connection);
        tls.client.transport_config(Arc::new(self.client_transport));
        let server = QuicServer::bind(loopback_address(), tls.server, self.config).unwrap();
        let mut peer = QuicPeer::connect(server.local_addr().unwrap(), tls.client.clone()).await;
        if self.authenticate_player {
            peer.authenticate(ACCESS_TOKEN).await;
        }
        QuicExchange {
            server,
            peer,
            client_config: tls.client,
            player_config: tls.player,
        }
    }
}

pub struct QuicExchange {
    server: QuicServer,
    pub peer: QuicPeer,
    client_config: ClientConfig,
    player_config: ClientConfig,
}

impl QuicExchange {
    pub async fn connect_sdk(&self) -> communication::RelayConnection {
        self.connect_sdk_with(self.client_config.clone(), None)
            .await
    }

    pub async fn connect_player_sdk(&self) -> communication::RelayConnection {
        self.connect_sdk_with(self.player_config.clone(), Some(ACCESS_TOKEN))
            .await
    }

    async fn connect_sdk_with(
        &self,
        connection_config: ClientConfig,
        token: Option<&str>,
    ) -> communication::RelayConnection {
        let mut config = communication::RelayConnectionConfig::new(
            self.server.local_addr().unwrap(),
            super::SERVER_NAME,
            connection_config,
        );
        config.access_token = token.map(str::to_owned);
        within_timeout(communication::RelayConnection::connect(config))
            .await
            .unwrap()
    }

    pub async fn observe_traffic(&self) -> crate::QuicTrafficObserver {
        within_timeout(self.server.observe_traffic()).await.unwrap()
    }

    pub async fn wait_for_an_idle_player_to_expire(&self) -> ConnectionError {
        let peer = QuicPeer::connect(
            self.server.local_addr().unwrap(),
            self.player_config.clone(),
        )
        .await;
        let reason = peer.closed().await;
        peer.close().await;
        reason
    }

    pub async fn wait(&mut self) -> Result<Broker, QuicServerError> {
        self.server.wait().await
    }

    pub async fn another_peer(&self) -> QuicPeer {
        QuicPeer::connect(
            self.server.local_addr().unwrap(),
            self.client_config.clone(),
        )
        .await
    }

    pub async fn try_another_peer(&self) -> Result<QuicPeer, ConnectionError> {
        QuicPeer::try_connect(
            self.server.local_addr().unwrap(),
            self.client_config.clone(),
        )
        .await
    }

    pub async fn shutdown(self) -> Broker {
        let broker = within_timeout(self.server.shutdown()).await.unwrap();
        self.peer.close().await;
        broker
    }
}
