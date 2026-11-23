use ::authentication::{AuthenticatedIdentity, AuthenticationError};
use ::authentication::{AuthenticationFuture, AuthenticationGateway};
use std::time::{Duration, SystemTime};

pub(super) const PLAYER_TOKEN: &str = "client-fixture-player-token";
const ISSUER: &str = "https://identity.example.test/client-fixtures";
const SESSION_LIFETIME: Duration = Duration::from_secs(600);

pub(super) struct PlayerAuthentication;

impl AuthenticationGateway for PlayerAuthentication {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            if token != PLAYER_TOKEN {
                return Err(AuthenticationError::InvalidToken);
            }
            AuthenticatedIdentity::new(
                ISSUER,
                "fixture-player",
                SystemTime::now() + SESSION_LIFETIME,
            )
        })
    }
}
