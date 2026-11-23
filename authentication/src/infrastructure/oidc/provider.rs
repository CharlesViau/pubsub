use super::{OidcConfig, OidcConfigurationError};
use jsonwebtoken::jwk::JwkSet;
use reqwest::{Client, Url, redirect::Policy};
use serde::Deserialize;
use serde::de::DeserializeOwned;

const MAX_PROVIDER_DOCUMENT_BYTES: usize = 1024 * 1024;

pub(super) struct Provider {
    client: Client,
    keys_url: Url,
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
}

impl Provider {
    pub(super) async fn discover(config: &OidcConfig) -> Result<Self, OidcConfigurationError> {
        let client = Client::builder()
            .timeout(config.request_timeout)
            .redirect(Policy::none())
            .build()
            .map_err(|_| OidcConfigurationError::ProviderUnavailable)?;
        let discovery_url = config.endpoint(&format!(
            "{}/.well-known/openid-configuration",
            config.issuer.trim_end_matches('/')
        ))?;
        let discovery: Discovery = read_document(&client, discovery_url)
            .await
            .map_err(|_| OidcConfigurationError::ProviderUnavailable)?;
        if discovery.issuer != config.issuer {
            return Err(OidcConfigurationError::InvalidDiscovery);
        }
        Ok(Self {
            client,
            keys_url: config.endpoint(&discovery.jwks_uri)?,
        })
    }

    pub(super) async fn signing_keys(&self) -> Result<JwkSet, OidcConfigurationError> {
        read_document(&self.client, self.keys_url.clone())
            .await
            .map_err(|_| OidcConfigurationError::ProviderUnavailable)
    }
}

async fn read_document<T: DeserializeOwned>(client: &Client, url: Url) -> Result<T, ()> {
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|_| ())?
        .error_for_status()
        .map_err(|_| ())?;
    if !response.status().is_success()
        || response
            .content_length()
            .is_some_and(|length| length > MAX_PROVIDER_DOCUMENT_BYTES as u64)
    {
        return Err(());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if chunk.len() > MAX_PROVIDER_DOCUMENT_BYTES.saturating_sub(body.len()) {
            return Err(());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| ())
}
