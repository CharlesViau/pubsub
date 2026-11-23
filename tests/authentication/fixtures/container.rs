use super::Error;
use super::command::{Container as OwnedContainer, create_container, docker};
use std::path::Path;

const DEFAULT_IMAGE: &str = "quay.io/keycloak/keycloak:26.8.2-3";

pub(super) struct Container {
    owned: OwnedContainer,
}

impl Container {
    pub fn start(realm_directory: &Path) -> Result<Self, Error> {
        let image = std::env::var("KEYCLOAK_TEST_IMAGE").unwrap_or_else(|_| DEFAULT_IMAGE.into());
        let owned = create_container(&[
            "--pull=never",
            "--publish",
            "127.0.0.1::8080",
            "--memory",
            "1g",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            &image,
            "start-dev",
            "--import-realm",
        ])?;
        docker([
            "cp",
            &realm_directory.join(".").to_string_lossy(),
            &format!("{}:/opt/keycloak/data/import", owned.name()),
        ])?;
        docker(["start", owned.name()])?;
        Ok(Self { owned })
    }

    pub fn address(&self) -> Result<String, Error> {
        docker(["port", self.owned.name(), "8080/tcp"])
    }

    pub fn remove(self) -> Result<(), Error> {
        self.owned.remove()
    }
}
