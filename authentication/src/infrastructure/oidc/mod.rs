mod config;
mod error;
mod provider;
mod signing_keys;
mod token_validator;

pub use config::OidcConfig;
pub use error::OidcConfigurationError;

use crate::application::{AuthenticationFuture, AuthenticationGateway};
use crate::domain::{AuthenticatedIdentity, AuthenticationError};
use provider::Provider;
use signing_keys::SigningKeys;
use token_validator::TokenValidator;

pub struct OidcAuthenticationGateway {
    config: OidcConfig,
    provider: Provider,
    keys: SigningKeys,
    tokens: TokenValidator,
}

impl OidcAuthenticationGateway {
    pub async fn discover(config: OidcConfig) -> Result<Self, OidcConfigurationError> {
        config.validate()?;
        if jsonwebtoken::crypto::CryptoProvider::try_get_default().is_none() {
            return Err(OidcConfigurationError::CryptographyUnavailable);
        }
        let provider = Provider::discover(&config).await?;
        let keys = SigningKeys::new(provider.signing_keys().await?)?;
        let tokens = TokenValidator::new(&config);
        Ok(Self {
            config,
            provider,
            keys,
            tokens,
        })
    }

    async fn authenticate_token(
        &self,
        access_token: &str,
    ) -> Result<AuthenticatedIdentity, AuthenticationError> {
        let key_id = self.tokens.signing_key_id(access_token)?;
        let key = self
            .keys
            .find(&key_id, &self.provider, &self.config)
            .await?;
        self.tokens.verify(access_token, &key)
    }
}

impl AuthenticationGateway for OidcAuthenticationGateway {
    fn authenticate<'a>(&'a self, access_token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(self.authenticate_token(access_token))
    }
}
