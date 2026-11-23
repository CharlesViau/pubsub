use super::Error;
use ::relay::{QuicServer, QuicServerConfig, TopicConfig};
use authentication::AuthenticationGateway;
use communication::quic::tls::{client_config_from_pem, server_config_from_pem};
use communication::{ConnectError, RelayConnection, RelayConnectionConfig};
use communication::{MessageLimits, TopicId};
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tls_fixtures::SelfSignedIdentity;

pub const A_TOPIC: TopicId = TopicId(41);
pub const A_PAYLOAD: &[u8] = b"authenticated publication";
const SERVER_NAME: &str = "localhost";
const CAPACITY: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

pub struct TestBroker {
    server: QuicServer,
    client_config: communication::quic::ClientConfig,
}

impl TestBroker {
    pub fn start(gateway: Arc<dyn AuthenticationGateway>) -> Result<Self, Error> {
        let identity = SelfSignedIdentity::generate(SERVER_NAME)?;
        let tls = server_config_from_pem(
            identity.certificate.as_bytes(),
            identity.private_key.as_bytes(),
        )?;
        Ok(Self {
            server: QuicServer::bind(loopback_address(), tls, server_config(gateway))?,
            client_config: client_config_from_pem(identity.certificate.as_bytes())?,
        })
    }

    pub async fn connect(&self, token: String) -> Result<RelayConnection, ConnectError> {
        let config = RelayConnectionConfig::new(
            self.server.local_addr().unwrap(),
            SERVER_NAME,
            self.client_config.clone(),
        )
        .with_access_token(token);
        RelayConnection::connect(config).await
    }

    pub async fn close(self) -> Result<(), Error> {
        tokio::time::timeout(OPERATION_TIMEOUT, self.server.shutdown()).await??;
        Ok(())
    }
}

fn server_config(gateway: Arc<dyn AuthenticationGateway>) -> QuicServerConfig {
    QuicServerConfig {
        limits: Default::default(),
        authentication: Some(gateway),
        command_capacity: CAPACITY,
        client_mailbox_capacity: CAPACITY,
        max_connections: CAPACITY,
        encoded_delivery_capacity: CAPACITY,
        delivery_batch_size: CAPACITY,
        connection_limits: Default::default(),
        request_timeouts: Default::default(),
        message_limits: MessageLimits::default(),
        topics: vec![TopicConfig {
            topic_id: broker::TopicId(A_TOPIC.0),
            max_pending_messages: CAPACITY,
        }],
    }
}

fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}
