use super::tls::trusted_tls;
use super::{QuicPeer, loopback_address, within_timeout};
use crate::fixtures::topic::{a_topic_id, another_topic_id, capacity_for_two_messages};
use broker::Broker;
use broker::infrastructure::quic::{QuicServer, QuicServerConfig, TopicConfig};
use protocol::FrameCodec;
use quinn::{ClientConfig, ConnectionError, TransportConfig};
use std::num::NonZeroUsize;
use std::sync::Arc;
use transport::quic as quinn;

const COMMAND_CAPACITY: usize = 16;
const MAX_CONNECTIONS: usize = 4;
const ENCODED_DELIVERY_CACHE_CAPACITY: usize = 16;

pub fn a_quic_exchange() -> QuicExchangeBuilder {
    QuicExchangeBuilder {
        config: QuicServerConfig {
            command_capacity: NonZeroUsize::new(COMMAND_CAPACITY).unwrap(),
            client_mailbox_capacity: NonZeroUsize::new(capacity_for_two_messages()).unwrap(),
            max_connections: NonZeroUsize::new(MAX_CONNECTIONS).unwrap(),
            encoded_delivery_capacity: NonZeroUsize::new(ENCODED_DELIVERY_CACHE_CAPACITY).unwrap(),
            codec: FrameCodec::default(),
            topics: [a_topic_id(), another_topic_id()]
                .map(|topic_id| TopicConfig {
                    topic_id,
                    max_pending_messages: NonZeroUsize::new(capacity_for_two_messages()).unwrap(),
                })
                .into(),
        },
        client_transport: TransportConfig::default(),
    }
}

pub struct QuicExchangeBuilder {
    config: QuicServerConfig,
    client_transport: TransportConfig,
}

impl QuicExchangeBuilder {
    pub fn without_datagrams(mut self) -> Self {
        self.client_transport.datagram_receive_buffer_size(None);
        self
    }

    pub fn with_datagram_capacity(mut self, capacity: usize) -> Self {
        self.client_transport
            .datagram_receive_buffer_size(Some(capacity));
        self
    }

    pub fn without_delivery_stream_credit(mut self) -> Self {
        self.client_transport
            .max_concurrent_uni_streams(0_u8.into());
        self
    }

    pub fn with_single_connection(mut self) -> Self {
        self.config.max_connections = NonZeroUsize::MIN;
        self
    }

    pub async fn build(self) -> QuicExchange {
        let mut tls = trusted_tls();
        tls.client.transport_config(Arc::new(self.client_transport));
        let server = QuicServer::bind(loopback_address(), tls.server, self.config).unwrap();
        let peer = QuicPeer::connect(server.local_addr().unwrap(), tls.client.clone()).await;
        QuicExchange {
            server,
            peer,
            client_config: tls.client,
        }
    }
}

pub struct QuicExchange {
    server: QuicServer,
    pub peer: QuicPeer,
    client_config: ClientConfig,
}

impl QuicExchange {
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
