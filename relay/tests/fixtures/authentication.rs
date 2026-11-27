use authentication::{
    AuthenticatedIdentity, AuthenticationError, AuthenticationFuture, AuthenticationGateway,
};
use broker_fixtures::authentication::{ISSUER, SUBJECT, an_authenticated_identity};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

pub const ACCESS_TOKEN: &str = "a-valid-player-token";
pub const SHORT_SESSION_LIFETIME: Duration = Duration::from_secs(2);
pub const INVALID_ACCESS_TOKEN: &str = "invalid-player-token";

pub fn an_authentication_request(token: &str) -> Vec<u8> {
    let mut encoded = Vec::new();
    protocol::FrameCodec::default()
        .encode_into(
            protocol::Frame {
                request_id: protocol::RequestId(1),
                packet: protocol::Packet::Authenticate(protocol::AuthenticationRequest::new(token)),
            },
            &mut encoded,
        )
        .unwrap();
    encoded
}

fn a_short_lived_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new(ISSUER, SUBJECT, SystemTime::now() + SHORT_SESSION_LIFETIME).unwrap()
}

pub struct TestAuthenticationGateway {
    pub result: Result<AuthenticatedIdentity, AuthenticationError>,
}

impl Default for TestAuthenticationGateway {
    fn default() -> Self {
        Self {
            result: Ok(an_authenticated_identity()),
        }
    }
}

impl AuthenticationGateway for TestAuthenticationGateway {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            if token != ACCESS_TOKEN {
                return Err(AuthenticationError::InvalidToken);
            }
            self.result.clone()
        })
    }
}

pub struct ShortLivedAuthenticationGateway;

impl AuthenticationGateway for ShortLivedAuthenticationGateway {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            let gateway = TestAuthenticationGateway {
                result: Ok(a_short_lived_identity()),
            };
            gateway.authenticate(token).await
        })
    }
}

#[derive(Default)]
pub struct PendingAuthenticationGateway {
    started: Notify,
    cancelled: Notify,
}

impl PendingAuthenticationGateway {
    pub async fn wait_until_started(&self) {
        super::quic::within_timeout(self.started.notified()).await;
    }

    pub async fn wait_until_cancelled(&self) {
        super::quic::within_timeout(self.cancelled.notified()).await;
    }
}

impl AuthenticationGateway for PendingAuthenticationGateway {
    fn authenticate<'a>(&'a self, _token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            let _in_progress = AuthenticationInProgress(&self.cancelled);
            self.started.notify_one();
            std::future::pending().await
        })
    }
}

/// Admits a player, then never answers when that player presents a fresh
/// token: an identity provider that stops responding mid-session.
#[derive(Default)]
pub struct UnansweredRefreshGateway {
    admitted: AtomicBool,
    refresh: PendingAuthenticationGateway,
}

impl UnansweredRefreshGateway {
    pub async fn wait_until_the_refresh_started(&self) {
        self.refresh.wait_until_started().await;
    }

    pub async fn wait_until_the_refresh_was_cancelled(&self) {
        self.refresh.wait_until_cancelled().await;
    }
}

impl AuthenticationGateway for UnansweredRefreshGateway {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        if self.admitted.swap(true, Ordering::Relaxed) {
            return self.refresh.authenticate(token);
        }
        Box::pin(async { Ok(an_authenticated_identity()) })
    }
}

struct AuthenticationInProgress<'a>(&'a Notify);

impl Drop for AuthenticationInProgress<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}
