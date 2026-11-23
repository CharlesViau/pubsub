use super::OidcConfigurationError;
use reqwest::Url;
use std::time::{Duration, Instant};

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_KEY_CACHE_TTL: Duration = Duration::from_secs(300);
const DEFAULT_MINIMUM_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_MAX_TOKEN_BYTES: usize = 16 * 1024;

pub struct OidcConfig {
    pub issuer: String,
    pub audience: String,
    pub allow_loopback_http: bool,
    pub request_timeout: Duration,
    pub key_cache_ttl: Duration,
    pub minimum_refresh_interval: Duration,
    pub max_token_bytes: usize,
}

impl OidcConfig {
    pub fn new(issuer: impl Into<String>, audience: impl Into<String>) -> Self {
        Self {
            issuer: issuer.into(),
            audience: audience.into(),
            allow_loopback_http: false,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            key_cache_ttl: DEFAULT_KEY_CACHE_TTL,
            minimum_refresh_interval: DEFAULT_MINIMUM_REFRESH_INTERVAL,
            max_token_bytes: DEFAULT_MAX_TOKEN_BYTES,
        }
    }

    pub(super) fn validate(&self) -> Result<(), OidcConfigurationError> {
        self.validate_issuer()?;
        if self.audience.trim().is_empty() {
            return Err(OidcConfigurationError::EmptyAudience);
        }
        let valid_durations = [
            self.request_timeout,
            self.key_cache_ttl,
            self.minimum_refresh_interval,
        ]
        .into_iter()
        .all(|duration| !duration.is_zero() && Instant::now().checked_add(duration).is_some());
        if !valid_durations
            || self.minimum_refresh_interval > self.key_cache_ttl
            || self.max_token_bytes == 0
        {
            return Err(OidcConfigurationError::InvalidLimits);
        }
        Ok(())
    }

    fn validate_issuer(&self) -> Result<(), OidcConfigurationError> {
        if self.endpoint(&self.issuer)?.query().is_some() {
            return Err(OidcConfigurationError::InvalidEndpoint);
        }
        Ok(())
    }

    pub(super) fn endpoint(&self, value: &str) -> Result<Url, OidcConfigurationError> {
        let url = Url::parse(value).map_err(|_| OidcConfigurationError::InvalidEndpoint)?;
        let secure = url.scheme() == "https";
        let local = self.allow_loopback_http && url.scheme() == "http" && is_loopback(&url);
        if !(secure || local)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.host_str().is_none()
        {
            return Err(OidcConfigurationError::InvalidEndpoint);
        }
        Ok(url)
    }
}

fn is_loopback(url: &Url) -> bool {
    url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    })
}
