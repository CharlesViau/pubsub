use super::command::{Container as OwnedContainer, create_container, docker};
use super::identity::{CERTIFICATE_FILE, PRIVATE_KEY_FILE};
use super::{A_TOPIC, Error};
use std::net::SocketAddr;
use std::path::Path;

const DEFAULT_IMAGE: &str = "pubsub:local";
const CONTAINER_PORT: &str = "5000/udp";
const PUBLISHED_PORT: &str = "127.0.0.1::5000/udp";
const CONTAINER_BIND: &str = "0.0.0.0:5000";
const CONTAINER_IDENTITY_DIRECTORY: &str = "/tls";
const STOP_TIMEOUT_SECS: &str = "15";

pub struct Container {
    owned: OwnedContainer,
}

impl Container {
    pub fn start(identity_directory: &Path) -> Result<Self, Error> {
        let image = std::env::var("PUBSUB_DOCKER_IMAGE").unwrap_or_else(|_| DEFAULT_IMAGE.into());
        let mount = format!(
            "type=bind,source={},target={CONTAINER_IDENTITY_DIRECTORY},readonly",
            identity_directory.display()
        );
        let owned = create_container(&[
            "--pull=never",
            "--publish",
            PUBLISHED_PORT,
            "--mount",
            &mount,
            &image,
            "--bind",
            CONTAINER_BIND,
            "--cert",
            &format!("{CONTAINER_IDENTITY_DIRECTORY}/{CERTIFICATE_FILE}"),
            "--key",
            &format!("{CONTAINER_IDENTITY_DIRECTORY}/{PRIVATE_KEY_FILE}"),
            "--service-ca",
            &format!("{CONTAINER_IDENTITY_DIRECTORY}/{CERTIFICATE_FILE}"),
            "--topic",
            &A_TOPIC.0.to_string(),
        ])?;
        docker(["start", owned.name()])?;
        Ok(Self { owned })
    }

    pub fn address(&self) -> Result<SocketAddr, Error> {
        Ok(docker(["port", self.owned.name(), CONTAINER_PORT])?.parse()?)
    }

    pub fn stop(&self) -> Result<i32, Error> {
        docker(["stop", "--time", STOP_TIMEOUT_SECS, self.owned.name()])?;
        Ok(docker([
            "inspect",
            "--format",
            "{{.State.ExitCode}}",
            self.owned.name(),
        ])?
        .parse()?)
    }

    pub fn remove(self) -> Result<(), Error> {
        self.owned.remove()
    }
}
