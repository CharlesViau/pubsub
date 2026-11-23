use crate::config::Config;
use crate::server::{BenchmarkServer, SERVER_NAME};
use crate::traffic::TrafficSample;
use crate::workload::Error;
use communication::TopicId;
use communication::{RelayConnection, RelayConnectionConfig};
use std::future::Future;
use std::time::Duration;

pub const INITIAL_CONNECTIONS: usize = 1;
pub const OBSERVATION_INTERVAL: Duration = Duration::from_millis(25);
pub const SNAPSHOT_LIMIT_MESSAGE: &str = "both traffic snapshots have already been taken";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
const REGISTERED_TOPIC: TopicId = TopicId(1);

pub async fn an_observation_server() -> ObservationServer {
    let config = Config::try_parse_from(["quic_load"]).unwrap();
    let server = within_timeout(BenchmarkServer::start(&config))
        .await
        .unwrap();
    let mut fixture = ObservationServer {
        server,
        clients: Vec::new(),
    };
    fixture.add_acknowledged_client().await;
    fixture
}

pub struct ObservationServer {
    server: BenchmarkServer,
    clients: Vec<RelayConnection>,
}

impl ObservationServer {
    pub async fn add_acknowledged_client(&mut self) {
        let config = RelayConnectionConfig::new(
            self.server.address,
            SERVER_NAME,
            self.server.connection_config.clone(),
        );
        let mut client = within_timeout(RelayConnection::connect(config))
            .await
            .unwrap();
        within_timeout(client.subscribe(REGISTERED_TOPIC))
            .await
            .unwrap();
        within_timeout(client.unsubscribe(REGISTERED_TOPIC))
            .await
            .unwrap();
        self.clients.push(client);
    }

    pub async fn snapshot(&mut self) -> Result<TrafficSample, Error> {
        within_timeout(self.server.snapshot_traffic()).await
    }

    pub async fn shutdown(self) -> Result<(), Error> {
        let result = within_timeout(self.server.shutdown()).await;
        for client in self.clients {
            within_timeout(client.close()).await.unwrap();
        }
        result
    }
}

async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the observation fixture operation completed")
}
