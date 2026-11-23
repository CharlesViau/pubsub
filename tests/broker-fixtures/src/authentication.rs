use ::authentication::AuthenticatedIdentity;
use std::time::{Duration, SystemTime};

pub const ISSUER: &str = "https://identity.example.test/realms/game";
pub const SUBJECT: &str = "player-account";
pub const SESSION_LIFETIME: Duration = Duration::from_secs(60);

pub fn an_authenticated_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new(ISSUER, SUBJECT, SystemTime::now() + SESSION_LIFETIME).unwrap()
}
