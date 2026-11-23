use super::Error;
use crate::server::SERVER_NAME;
use communication::quic::{ClientConfig, TransportConfig};
use communication::{RelayConnection, RelayConnectionConfig};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct ClientConnector {
    address: SocketAddr,
    connection_config: ClientConfig,
    request_timeout: Duration,
}

impl ClientConnector {
    pub fn new(
        address: SocketAddr,
        connection_config: ClientConfig,
        request_timeout: Duration,
    ) -> Self {
        Self {
            address,
            connection_config,
            request_timeout,
        }
    }

    pub async fn connect(&self, slow: bool) -> Result<RelayConnection, Error> {
        let mut config =
            RelayConnectionConfig::new(self.address, SERVER_NAME, self.connection_config.clone());
        config.request_timeout = self.request_timeout;
        config.shutdown_timeout = SHUTDOWN_TIMEOUT;
        if slow {
            let mut transport = TransportConfig::default();
            transport.max_concurrent_uni_streams(0_u32.into());
            config
                .connection_config
                .transport_config(Arc::new(transport));
        }
        Ok(RelayConnection::connect(config).await?)
    }
}
