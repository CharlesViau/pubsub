use super::super::ClientListener;
use crate::QuicServerConfig;
use crate::fixtures::quic::trusted_tls;
use crate::quic::acceptor::ClientAcceptor;
use crate::quic::server::close_endpoint;
use broker::{Broker, RunningBroker};
use communication::quic::{Connection, ConnectionError, Endpoint};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::time::Duration;

const SERVER_NAME: &str = "localhost";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn a_listener_with_a_finished_client() -> AdmissionFixture {
    let tls = trusted_tls(false);
    let endpoint = Endpoint::server(tls.server, loopback_address()).unwrap();
    let mut client_endpoint = Endpoint::client(loopback_address()).unwrap();
    client_endpoint.set_default_client_config(tls.client);
    let config = QuicServerConfig {
        limits: Default::default(),
        authentication: None,
        delivery_batch_size: std::num::NonZeroUsize::new(crate::DEFAULT_DELIVERY_BATCH_SIZE)
            .unwrap(),
        connection_limits: Default::default(),
        request_timeouts: Default::default(),
        command_capacity: NonZeroUsize::MIN,
        client_mailbox_capacity: NonZeroUsize::MIN,
        max_connections: NonZeroUsize::MIN,
        encoded_delivery_capacity: NonZeroUsize::MIN,
        message_limits: communication::MessageLimits::default(),
        topics: Vec::new(),
    };
    let broker = RunningBroker::start(Broker::default(), config.command_capacity);
    let acceptor = ClientAcceptor::new(broker.handle().clone(), &config);
    let mut listener = ClientListener::new(endpoint, acceptor, config.max_connections.get());
    let finished = listener.client_tasks.spawn(async { Ok(()) });
    complete(async {
        while !finished.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    AdmissionFixture {
        listener,
        client_endpoint,
        broker,
    }
}

pub struct AdmissionFixture {
    listener: ClientListener,
    client_endpoint: Endpoint,
    broker: RunningBroker,
}

impl AdmissionFixture {
    pub async fn connect_replacement(&mut self) -> Result<Connection, ConnectionError> {
        let connecting = self
            .client_endpoint
            .connect(self.listener.endpoint.local_addr().unwrap(), SERVER_NAME)
            .unwrap();
        let incoming = complete(self.listener.endpoint.accept())
            .await
            .expect("the replacement connection arrives");
        self.listener
            .admit_connection(incoming)
            .expect("finished clients can be joined before admission");
        complete(connecting).await
    }

    pub async fn shutdown(self) {
        self.client_endpoint
            .close(0_u32.into(), b"fixture complete");
        close_endpoint(&self.listener.endpoint);
        complete(self.listener.run()).await.unwrap();
        complete(self.broker.shutdown()).await.unwrap();
        complete(self.client_endpoint.wait_idle()).await;
    }
}

fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the admission fixture operation completed")
}
