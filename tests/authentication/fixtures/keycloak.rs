use super::Error;
use super::container::Container;
use super::realm::{CLIENT_ID, REALM, write_test_realm};
use reqwest::Client;
use serde_json::Value;
use std::io;
use std::time::Duration;
use tempfile::TempDir;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const READINESS_INTERVAL: Duration = Duration::from_millis(250);

pub struct KeycloakServer {
    container: Container,
    _directory: TempDir,
    client: Client,
    issuer: String,
    client_secret: String,
}

impl KeycloakServer {
    pub async fn start() -> Result<Self, Error> {
        let directory = tempfile::tempdir()?;
        let client_secret = write_test_realm(directory.path())?;
        let container = Container::start(directory.path())?;
        let issuer = format!("http://{}/realms/{REALM}", container.address()?);
        let server = Self {
            container,
            _directory: directory,
            client: Client::builder().timeout(HTTP_TIMEOUT).build()?,
            issuer,
            client_secret,
        };
        server.wait_until_ready().await?;
        Ok(server)
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub async fn access_token(&self) -> Result<String, Error> {
        let response: Value = self
            .client
            .post(format!("{}/protocol/openid-connect/token", self.issuer))
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", CLIENT_ID),
                ("client_secret", &self.client_secret),
            ])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        response["access_token"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| io::Error::other("Keycloak did not issue an access token").into())
    }

    pub fn close(self) -> Result<(), Error> {
        self.container.remove()
    }

    async fn wait_until_ready(&self) -> Result<(), Error> {
        let discovery = format!("{}/.well-known/openid-configuration", self.issuer);
        tokio::time::timeout(STARTUP_TIMEOUT, async {
            loop {
                if let Ok(response) = self.client.get(&discovery).send().await
                    && response.status().is_success()
                {
                    return;
                }
                tokio::time::sleep(READINESS_INTERVAL).await;
            }
        })
        .await
        .map_err(|_| io::Error::other("Keycloak did not become ready before its deadline"))?;
        Ok(())
    }
}
