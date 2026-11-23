use ::authentication::{AuthenticatedIdentity, AuthenticationError};
use ::authentication::{AuthenticationFuture, AuthenticationGateway};
use std::time::{Duration, SystemTime};

pub(super) const PLAYER_TOKEN: &str = "first-player-access-token";
pub(super) const ANOTHER_PLAYER_TOKEN: &str = "another-player-access-token";
const ISSUER: &str = "https://identity.example.test/realms/game";
const SESSION_LIFETIME: Duration = Duration::from_secs(600);

pub(super) struct PlayerAuthentication;

impl AuthenticationGateway for PlayerAuthentication {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            let subject = match token {
                PLAYER_TOKEN => "first-player",
                ANOTHER_PLAYER_TOKEN => "another-player",
                _ => return Err(AuthenticationError::InvalidToken),
            };
            AuthenticatedIdentity::new(ISSUER, subject, SystemTime::now() + SESSION_LIFETIME)
        })
    }
}
