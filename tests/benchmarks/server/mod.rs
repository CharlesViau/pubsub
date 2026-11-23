mod runtime;

pub(crate) use runtime::{
    Error, Identity, SERVER_NAME, SHUTDOWN_TIMEOUT, TrafficObservation, control, loopback_address,
    settings,
};

use crate::config::Config;
use crate::traffic::TrafficSample;
use ::relay::QuicServer;
use communication::quic::ClientConfig;
use runtime::ServerProcess;
use settings::Settings;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use tokio::time::timeout;

pub struct BenchmarkServer {
    owner: ServerOwner,
    pub address: SocketAddr,
    pub connection_config: ClientConfig,
}

enum ServerOwner {
    InProcess {
        server: QuicServer,
        observation: TrafficObservation,
    },
    Isolated(Box<ServerProcess>),
}

impl BenchmarkServer {
    pub async fn start(config: &Config) -> Result<Self, Error> {
        let identity = Identity::generate()?;
        let connection_config = identity.client_config()?;
        let settings = Settings::for_workload(config);
        let (owner, address) = start_server(config.isolated_server, settings, identity).await?;
        Ok(Self {
            owner,
            address,
            connection_config,
        })
    }

    pub async fn snapshot_traffic(&mut self) -> Result<TrafficSample, Error> {
        match &mut self.owner {
            ServerOwner::InProcess {
                server,
                observation,
            } => observation.snapshot(server).await,
            ServerOwner::Isolated(server) => server.snapshot_traffic().await,
        }
    }

    pub async fn shutdown(self) -> Result<(), Error> {
        match self.owner {
            ServerOwner::InProcess {
                server,
                observation,
            } => {
                drop(observation);
                timeout(SHUTDOWN_TIMEOUT, server.shutdown()).await??;
                Ok(())
            }
            ServerOwner::Isolated(server) => server.shutdown().await,
        }
    }
}

async fn start_server(
    isolated: bool,
    settings: Settings,
    identity: Identity,
) -> Result<(ServerOwner, SocketAddr), Error> {
    if isolated {
        let (server, address) = ServerProcess::start(&settings, &identity).await?;
        return Ok((ServerOwner::Isolated(Box::new(server)), address));
    }
    let server = QuicServer::bind(
        loopback_address(),
        identity.server_config()?,
        settings.broker_config(),
    )?;
    let address = server.local_addr()?;
    Ok((
        ServerOwner::InProcess {
            server,
            observation: TrafficObservation::default(),
        },
        address,
    ))
}

impl Settings {
    fn for_workload(config: &Config) -> Self {
        Self {
            workers: config.server_workers,
            topics: std::num::NonZeroU32::new(config.topics as u32)
                .expect("the configured topic count fits a nonzero u32"),
            max_connections: NonZeroUsize::new(config.connection_budget())
                .expect("the workload has at least one connection"),
            command_capacity: config.command_capacity,
            mailbox_capacity: config.mailbox_capacity,
            delivery_batch_size: config.delivery_batch_size,
        }
    }
}
