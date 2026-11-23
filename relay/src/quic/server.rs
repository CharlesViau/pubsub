use super::acceptor::ClientAcceptor;
use super::listener::ClientListener;
use super::{QuicServerConfig, QuicServerError, QuicTrafficObserver};
use crate::metrics::RelayMetrics;
use broker::commands::CaptureClientConnections;
use broker::{Broker, BrokerHandle, RunningBroker};
use communication::quic;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::task::JoinHandle;

const SERVER_SHUTDOWN: quic::VarInt = quic::VarInt::from_u32(0);

pub struct QuicServer {
    endpoint: quic::Endpoint,
    broker_handle: BrokerHandle,
    metrics: Arc<RelayMetrics>,
    server_task: Option<JoinHandle<Result<Broker, QuicServerError>>>,
}

impl QuicServer {
    pub fn bind(
        address: SocketAddr,
        quic_server_config: quic::ServerConfig,
        config: QuicServerConfig,
    ) -> Result<Self, QuicServerError> {
        config.validate_broker_settings()?;
        let quic_server_config = config.communication_config().apply_to(quic_server_config)?;
        let endpoint = quic::Endpoint::server(quic_server_config, address)?;
        let broker = RunningBroker::start(config.create_broker(), config.command_capacity);
        let broker_handle = broker.handle().clone();
        let metrics = Arc::new(RelayMetrics::default());
        let server_task = tokio::spawn(supervise_connections(
            endpoint.clone(),
            config,
            broker,
            metrics.clone(),
        ));
        Ok(Self {
            endpoint,
            broker_handle,
            metrics,
            server_task: Some(server_task),
        })
    }

    /// Running totals of refused connections, dropped deliveries and other
    /// events worth watching. The handle stays valid after shutdown.
    pub fn metrics(&self) -> Arc<RelayMetrics> {
        self.metrics.clone()
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.endpoint.local_addr()
    }

    pub async fn observe_traffic(&self) -> Result<QuicTrafficObserver, QuicServerError> {
        let connections = self.broker_handle.request(CaptureClientConnections).await?;
        Ok(QuicTrafficObserver::new(connections))
    }

    pub async fn wait(&mut self) -> Result<Broker, QuicServerError> {
        let server_task = self
            .server_task
            .as_mut()
            .ok_or(QuicServerError::AlreadyJoined)?;
        let result = server_task.await;
        self.server_task = None;
        result?
    }

    pub async fn shutdown(mut self) -> Result<Broker, QuicServerError> {
        close_endpoint(&self.endpoint);
        let result = self.wait().await;
        self.endpoint.wait_idle().await;
        result
    }
}

impl Drop for QuicServer {
    fn drop(&mut self) {
        close_endpoint(&self.endpoint);
    }
}

async fn supervise_connections(
    endpoint: quic::Endpoint,
    config: QuicServerConfig,
    mut broker: RunningBroker,
    metrics: Arc<RelayMetrics>,
) -> Result<Broker, QuicServerError> {
    let client_acceptor =
        ClientAcceptor::new(broker.handle().clone(), &config).with_metrics(metrics);
    let listener = ClientListener::new(
        endpoint.clone(),
        client_acceptor,
        config.max_connections.get(),
    );
    let listening = listener.run();
    tokio::pin!(listening);

    tokio::select! {
        broker_result = broker.wait() => {
            close_endpoint(&endpoint);
            let _ = listening.await;
            broker_result.map_err(QuicServerError::from)
        }
        clients_result = &mut listening => {
            let broker = broker.shutdown().await?;
            clients_result?;
            Ok(broker)
        }
    }
}

pub(super) fn close_endpoint(endpoint: &quic::Endpoint) {
    endpoint.close(SERVER_SHUTDOWN, b"server shutdown");
}

#[cfg(test)]
#[path = "../../tests/quic_server_lifecycle.rs"]
mod tests;
