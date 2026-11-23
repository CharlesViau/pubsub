use super::client_connector::ClientConnector;
use crate::config::Config;
use crate::server::BenchmarkServer;
use crate::traffic::TrafficSample;
use communication::RelayConnection;
use std::error::Error;

pub struct Network {
    server: BenchmarkServer,
    connector: ClientConnector,
}

impl Network {
    pub async fn bind(config: &Config) -> Result<Self, Box<dyn Error + Send + Sync>> {
        let server = BenchmarkServer::start(config).await?;
        let connector = ClientConnector::new(
            server.address,
            server.connection_config.clone(),
            config.drain_timeout,
        );
        Ok(Self { server, connector })
    }

    pub fn connector(&self) -> ClientConnector {
        self.connector.clone()
    }

    pub async fn shutdown(self) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.server.shutdown().await
    }

    pub async fn snapshot_traffic(
        &mut self,
    ) -> Result<TrafficSample, Box<dyn Error + Send + Sync>> {
        self.server.snapshot_traffic().await
    }

    pub async fn connect(
        &self,
        slow: bool,
    ) -> Result<RelayConnection, Box<dyn Error + Send + Sync>> {
        self.connector.connect(slow).await
    }
}
