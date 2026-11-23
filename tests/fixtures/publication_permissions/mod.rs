mod authentication;
mod tls;

use ::relay::{QuicServer, QuicServerConfig, TopicConfig};
use authentication::{ANOTHER_PLAYER_TOKEN, PLAYER_TOKEN, PlayerAuthentication};
use communication::quic;
use communication::{MessageLimits, TopicId};
use communication::{RelayConnection, RelayConnectionConfig};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tls::{SERVER_NAME, TrustedTls};

pub const A_TOPIC: TopicId = TopicId(41);
pub const ANOTHER_TOPIC: TopicId = TopicId(73);
pub const A_PAYLOAD: &[u8] = b"a publication authorized by the service";
const CAPACITY: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

pub fn a_publication_broker() -> PublicationBrokerBuilder {
    PublicationBrokerBuilder {
        topics: vec![A_TOPIC],
    }
}

pub struct PublicationBrokerBuilder {
    topics: Vec<TopicId>,
}

impl PublicationBrokerBuilder {
    pub fn with_topic(mut self, topic: TopicId) -> Self {
        self.topics.push(topic);
        self
    }

    pub fn build(self) -> PublicationBroker {
        let tls = TrustedTls::generate();
        let config = QuicServerConfig {
            limits: Default::default(),
            authentication: Some(Arc::new(PlayerAuthentication)),
            command_capacity: CAPACITY,
            client_mailbox_capacity: CAPACITY,
            max_connections: CAPACITY,
            encoded_delivery_capacity: CAPACITY,
            delivery_batch_size: CAPACITY,
            connection_limits: Default::default(),
            request_timeouts: Default::default(),
            message_limits: MessageLimits::default(),
            topics: self
                .topics
                .into_iter()
                .map(|topic| TopicConfig {
                    topic_id: broker::TopicId(topic.0),
                    max_pending_messages: CAPACITY,
                })
                .collect(),
        };
        let server = QuicServer::bind(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            tls.server,
            config,
        )
        .unwrap();
        PublicationBroker {
            server,
            service_config: tls.service,
            player_config: tls.player,
        }
    }
}

pub struct PublicationBroker {
    server: QuicServer,
    service_config: quic::ClientConfig,
    player_config: quic::ClientConfig,
}

impl PublicationBroker {
    pub async fn service(&self) -> RelayConnection {
        self.connect(self.service_config.clone(), None).await
    }

    pub async fn player(&self) -> RelayConnection {
        self.connect(self.player_config.clone(), Some(PLAYER_TOKEN))
            .await
    }

    pub async fn another_player(&self) -> RelayConnection {
        self.connect(self.player_config.clone(), Some(ANOTHER_PLAYER_TOKEN))
            .await
    }

    async fn connect(&self, tls: quic::ClientConfig, token: Option<&str>) -> RelayConnection {
        let mut config =
            RelayConnectionConfig::new(self.server.local_addr().unwrap(), SERVER_NAME, tls);
        if let Some(token) = token {
            config = config.with_access_token(token);
        }
        complete(RelayConnection::connect(config)).await.unwrap()
    }

    pub async fn close(self, clients: impl IntoIterator<Item = RelayConnection>) {
        for client in clients {
            complete(client.close()).await.unwrap();
        }
        complete(self.server.shutdown()).await.unwrap();
    }
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the publication permission exchange completed before its deadline")
}
