use super::provider::Provider;
use super::{OidcConfig, OidcConfigurationError};
use authentication::AuthenticationError;
use jsonwebtoken::jwk::{
    AlgorithmParameters, Jwk, JwkSet, KeyAlgorithm, KeyOperations, PublicKeyUse,
};
use jsonwebtoken::{DecodingKey, DecodingKeyKind};
use std::collections::HashMap;
use std::time::Instant;
use tokio::sync::{Mutex, RwLock};

const MAX_SIGNING_KEYS: usize = 64;
const MIN_RSA_BITS: usize = 2048;
const MAX_RSA_BITS: usize = 8192;

pub(super) struct SigningKeys {
    cached: RwLock<KeySet>,
    last_refresh_attempt: Mutex<Option<Instant>>,
}

struct KeySet {
    keys: HashMap<String, DecodingKey>,
    fetched_at: Instant,
}

impl SigningKeys {
    pub(super) fn new(document: JwkSet) -> Result<Self, OidcConfigurationError> {
        Ok(Self {
            cached: RwLock::new(KeySet::parse(document)?),
            last_refresh_attempt: Mutex::new(None),
        })
    }

    pub(super) async fn find(
        &self,
        key_id: &str,
        provider: &Provider,
        config: &OidcConfig,
    ) -> Result<DecodingKey, AuthenticationError> {
        if let Some(key) = self.current_key(key_id, config).await {
            return Ok(key);
        }
        self.refresh(key_id, provider, config).await?;
        self.current_key(key_id, config)
            .await
            .ok_or(AuthenticationError::UnknownSigningKey)
    }

    async fn current_key(&self, key_id: &str, config: &OidcConfig) -> Option<DecodingKey> {
        let cached = self.cached.read().await;
        if cached.fetched_at.elapsed() >= config.key_cache_ttl {
            return None;
        }
        cached.keys.get(key_id).cloned()
    }

    async fn refresh(
        &self,
        key_id: &str,
        provider: &Provider,
        config: &OidcConfig,
    ) -> Result<(), AuthenticationError> {
        let mut last_attempt = self.last_refresh_attempt.lock().await;
        if self.current_key(key_id, config).await.is_some() {
            return Ok(());
        }
        if last_attempt.is_some_and(|attempt| attempt.elapsed() < config.minimum_refresh_interval) {
            return self.require_fresh_cache(config).await;
        }
        *last_attempt = Some(Instant::now());
        let document = provider
            .signing_keys()
            .await
            .map_err(|_| AuthenticationError::Unavailable)?;
        let replacement = KeySet::parse(document).map_err(|_| AuthenticationError::Unavailable)?;
        *self.cached.write().await = replacement;
        Ok(())
    }

    async fn require_fresh_cache(&self, config: &OidcConfig) -> Result<(), AuthenticationError> {
        if self.cached.read().await.fetched_at.elapsed() >= config.key_cache_ttl {
            return Err(AuthenticationError::Unavailable);
        }
        Ok(())
    }
}

impl KeySet {
    fn parse(document: JwkSet) -> Result<Self, OidcConfigurationError> {
        if document.keys.len() > MAX_SIGNING_KEYS {
            return Err(OidcConfigurationError::InvalidSigningKeys);
        }
        let mut keys = HashMap::new();
        for jwk in document
            .keys
            .iter()
            .filter(|key| supports_access_tokens(key))
        {
            let key_id = jwk
                .common
                .key_id
                .as_ref()
                .filter(|id| !id.trim().is_empty())
                .ok_or(OidcConfigurationError::InvalidSigningKeys)?;
            let key = DecodingKey::from_jwk(jwk)
                .map_err(|_| OidcConfigurationError::InvalidSigningKeys)?;
            validate_rsa_size(&key)?;
            if keys.insert(key_id.clone(), key).is_some() {
                return Err(OidcConfigurationError::InvalidSigningKeys);
            }
        }
        if keys.is_empty() {
            return Err(OidcConfigurationError::InvalidSigningKeys);
        }
        Ok(Self {
            keys,
            fetched_at: Instant::now(),
        })
    }
}

fn supports_access_tokens(key: &Jwk) -> bool {
    matches!(key.algorithm, AlgorithmParameters::RSA(_))
        && key
            .common
            .key_algorithm
            .as_ref()
            .is_none_or(|algorithm| *algorithm == KeyAlgorithm::RS256)
        && key
            .common
            .public_key_use
            .as_ref()
            .is_none_or(|usage| *usage == PublicKeyUse::Signature)
        && key
            .common
            .key_operations
            .as_ref()
            .is_none_or(|operations| operations.contains(&KeyOperations::Verify))
}

fn validate_rsa_size(key: &DecodingKey) -> Result<(), OidcConfigurationError> {
    let DecodingKeyKind::RsaModulusExponent { n, .. } = key.kind() else {
        return Err(OidcConfigurationError::InvalidSigningKeys);
    };
    let first_nonzero = n
        .iter()
        .position(|byte| *byte != 0)
        .ok_or(OidcConfigurationError::InvalidSigningKeys)?;
    let bits = (n.len() - first_nonzero) * 8 - n[first_nonzero].leading_zeros() as usize;
    if !(MIN_RSA_BITS..=MAX_RSA_BITS).contains(&bits) {
        return Err(OidcConfigurationError::InvalidSigningKeys);
    }
    Ok(())
}
