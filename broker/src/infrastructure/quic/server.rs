use super::listener::SessionListener;
use super::session::SessionContext;
use super::{QuicServerConfig, QuicServerError};
use crate::Broker;
use crate::infrastructure::tokio_broker::RunningBroker;
use std::io;
use std::net::SocketAddr;
use tokio::task::JoinHandle;
use transport::quic;

const SERVER_SHUTDOWN: quic::VarInt = quic::VarInt::from_u32(0);

pub struct QuicServer {
    endpoint: quic::Endpoint,
    running: Option<JoinHandle<Result<Broker, QuicServerError>>>,
}

impl QuicServer {
    pub fn bind(
        address: SocketAddr,
        tls: quic::ServerConfig,
        config: QuicServerConfig,
    ) -> io::Result<Self> {
        let endpoint = quic::Endpoint::server(tls, address)?;
        let running = tokio::spawn(serve_connections(endpoint.clone(), config));
        Ok(Self {
            endpoint,
            running: Some(running),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.endpoint.local_addr()
    }

    pub async fn shutdown(mut self) -> Result<Broker, QuicServerError> {
        close_endpoint(&self.endpoint);
        self.running
            .take()
            .expect("the server task is owned until shutdown")
            .await?
    }
}

impl Drop for QuicServer {
    fn drop(&mut self) {
        close_endpoint(&self.endpoint);
    }
}

async fn serve_connections(
    endpoint: quic::Endpoint,
    config: QuicServerConfig,
) -> Result<Broker, QuicServerError> {
    let broker = RunningBroker::start(config.create_broker(), config.command_capacity);
    let context = SessionContext::new(broker.handle().clone(), &config);
    let listener = SessionListener::new(endpoint, context, config.max_connections.get());
    let sessions_result = listener.run().await;
    let broker = broker.shutdown().await?;
    sessions_result?;
    Ok(broker)
}

pub(super) fn close_endpoint(endpoint: &quic::Endpoint) {
    endpoint.close(SERVER_SHUTDOWN, b"server shutdown");
}
