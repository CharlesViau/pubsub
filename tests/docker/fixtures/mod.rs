#[path = "../../fixtures/commands/docker.rs"]
mod command;
mod container;
mod identity;

use communication::TopicId;
use communication::{RelayConnection, RelayConnectionConfig};
use container::Container;
use identity::Identity;
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub const A_TOPIC: TopicId = TopicId(41);
pub const A_PAYLOAD: &[u8] = b"\0docker\xffpubsub";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(15);

pub fn a_docker_server() -> Result<DockerServer, Error> {
    let identity = Identity::generate()?;
    let container = Container::start(identity.directory())?;
    let address = container.address()?;
    Ok(DockerServer {
        container,
        identity,
        address,
    })
}

pub struct DockerServer {
    container: Container,
    identity: Identity,
    address: SocketAddr,
}

impl DockerServer {
    pub async fn connect(&self) -> Result<RelayConnection, Error> {
        let config = RelayConnectionConfig::new(
            self.address,
            identity::SERVER_NAME,
            self.identity.client_config()?,
        );
        Ok(complete(RelayConnection::connect(config)).await?)
    }

    pub fn stop(&self) -> Result<i32, Error> {
        self.container.stop()
    }

    pub fn remove(self) -> Result<(), Error> {
        self.container.remove()
    }
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the Docker smoke exchange completed before its deadline")
}
