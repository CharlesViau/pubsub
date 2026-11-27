use super::authentication::{PLAYER_TOKEN, PlayerAuthentication};
use super::tls::TrustedTls;
use super::{SERVER_NAME, a_topic_id, another_topic_id, loopback_address, within_timeout};
use ::relay::{QuicServer, QuicServerConfig, TopicConfig};
use broker::Broker;
use broker::TopicId as BrokerTopicId;
use communication::MessageLimits;
use communication::quic::{ClientConfig as ConnectionConfig, ConnectionLimits, TransportConfig};
use communication::{RelayConnection, RelayConnectionConfig};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

const A_SHORT_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const COMMAND_CAPACITY: usize = 16;
const MAILBOX_CAPACITY: usize = 8;
const MAX_CONNECTIONS: usize = 4;
const DELIVERY_CACHE_CAPACITY: usize = 16;

pub fn a_test_server() -> TestServerBuilder {
    TestServerBuilder {
        config: QuicServerConfig {
            authentication: None,
            delivery_batch_size: std::num::NonZeroUsize::new(::relay::DEFAULT_DELIVERY_BATCH_SIZE)
                .unwrap(),
            connection_limits: Default::default(),
            request_timeouts: Default::default(),
            command_capacity: NonZeroUsize::new(COMMAND_CAPACITY).unwrap(),
            client_mailbox_capacity: NonZeroUsize::new(MAILBOX_CAPACITY).unwrap(),
            max_connections: NonZeroUsize::new(MAX_CONNECTIONS).unwrap(),
            encoded_delivery_capacity: NonZeroUsize::new(DELIVERY_CACHE_CAPACITY).unwrap(),
            message_limits: MessageLimits::default(),
            topics: [a_topic_id(), another_topic_id()]
                .map(|topic_id| TopicConfig {
                    topic_id: BrokerTopicId(topic_id.0),
                    max_pending_messages: NonZeroUsize::new(MAILBOX_CAPACITY).unwrap(),
                })
                .into(),
            ..Default::default()
        },
    }
}

pub struct TestServerBuilder {
    config: QuicServerConfig,
}

impl TestServerBuilder {
    pub fn with_player_authentication(mut self) -> Self {
        self.config.authentication = Some(Arc::new(PlayerAuthentication));
        self
    }

    /// Limits what the relay accepts in one message and how much each of
    /// its connections buffers.
    pub fn with_limits(mut self, messages: MessageLimits, connections: ConnectionLimits) -> Self {
        self.config.message_limits = messages;
        self.config.connection_limits = connections;
        self
    }

    pub fn with_mailbox_capacity(mut self, capacity: usize) -> Self {
        self.config.client_mailbox_capacity =
            NonZeroUsize::new(capacity).expect("the fixture mailbox capacity is positive");
        self
    }

    pub fn build(self) -> TestServer {
        let tls = TrustedTls::generate();
        TestServer {
            server: QuicServer::bind(loopback_address(), tls.server, self.config).unwrap(),
            connection_config: tls.service,
            player_config: tls.player,
        }
    }
}

pub struct TestServer {
    server: QuicServer,
    connection_config: ConnectionConfig,
    player_config: ConnectionConfig,
}

impl TestServer {
    pub fn address(&self) -> SocketAddr {
        self.server.local_addr().unwrap()
    }

    pub fn client_config(&self) -> RelayConnectionConfig {
        self.client_config_for_name(SERVER_NAME)
    }

    pub fn client_config_for_name(&self, server_name: &str) -> RelayConnectionConfig {
        RelayConnectionConfig::new(self.address(), server_name, self.connection_config.clone())
    }

    pub async fn connect(&self) -> RelayConnection {
        within_timeout(RelayConnection::connect(self.client_config()))
            .await
            .unwrap()
    }

    /// Connects a service that applies the same limits as a relay built
    /// [`with_limits`](TestServerBuilder::with_limits), and that gives up on
    /// a request quickly enough for a stalled exchange to fail its test.
    pub async fn connect_with_limits(
        &self,
        messages: MessageLimits,
        connections: ConnectionLimits,
    ) -> RelayConnection {
        let mut config = self.client_config();
        config.message_limits = messages;
        config.request_timeout = A_SHORT_REQUEST_TIMEOUT;
        let config = config
            .with_connection_limits(connections)
            .expect("the fixture limits can hold the fixture messages");
        within_timeout(RelayConnection::connect(config))
            .await
            .unwrap()
    }

    pub async fn connect_player(&self) -> RelayConnection {
        let config =
            RelayConnectionConfig::new(self.address(), SERVER_NAME, self.player_config.clone())
                .with_access_token(PLAYER_TOKEN);
        within_timeout(RelayConnection::connect(config))
            .await
            .unwrap()
    }

    pub async fn connect_without_delivery_stream_credit(&self) -> RelayConnection {
        let mut config = self.client_config();
        let mut transport = TransportConfig::default();
        transport.max_concurrent_uni_streams(0_u32.into());
        config
            .connection_config
            .transport_config(Arc::new(transport));
        within_timeout(RelayConnection::connect(config))
            .await
            .unwrap()
    }

    pub async fn shutdown(self) -> Broker {
        within_timeout(self.server.shutdown()).await.unwrap()
    }
}
