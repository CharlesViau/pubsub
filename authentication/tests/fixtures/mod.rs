mod issuer;
pub mod issuer_requests;
mod token;

pub use issuer::{
    TestIssuer, blocked_refresh_configuration, poll_pending, signing_keys, within_refresh_timeout,
};
pub use token::{
    A_SUBJECT, AUDIENCE, ROTATED_KEY_ID, an_expiration_timestamp,
    an_oversized_token_with_an_unknown_key, invalid_access_tokens,
};

use authentication::OidcConfig;
use std::time::Duration;

pub const CACHE_TTL: Duration = Duration::from_millis(40);
pub const REFRESH_INTERVAL: Duration = Duration::from_millis(10);

pub fn configuration(issuer: &TestIssuer) -> OidcConfig {
    let mut config = OidcConfig::new(issuer.url(), AUDIENCE);
    config.allow_loopback_http = true;
    config
}
