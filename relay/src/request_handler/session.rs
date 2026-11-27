use authentication::{AuthenticatedIdentity, AuthenticationError, AuthenticationGateway};
use broker::{ClientId, ClientIdentityRefresher};
use communication::AuthenticationRejection;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::watch;
use tokio::time::Instant;

/// Lets an authenticated player extend its session with a fresh access token.
///
/// A refresh only succeeds for the identity that opened the connection, so a
/// connection can never change hands.
pub struct SessionRefresher {
    gateway: Arc<dyn AuthenticationGateway>,
    identities: Arc<dyn ClientIdentityRefresher>,
    client_id: ClientId,
    identity: AuthenticatedIdentity,
    expiry: watch::Sender<Instant>,
}

impl SessionRefresher {
    /// Returns the refresher together with the receiver that reports the
    /// session's current expiration deadline.
    pub fn new(
        gateway: Arc<dyn AuthenticationGateway>,
        identities: Arc<dyn ClientIdentityRefresher>,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
        expires: Instant,
    ) -> (Self, watch::Receiver<Instant>) {
        let (expiry, deadline) = watch::channel(expires);
        (
            Self {
                gateway,
                identities,
                client_id,
                identity,
                expiry,
            },
            deadline,
        )
    }

    pub async fn refresh(&self, access_token: &str) -> Result<(), AuthenticationRejection> {
        let renewed =
            self.gateway
                .authenticate(access_token)
                .await
                .map_err(|error| match error {
                    AuthenticationError::Unavailable => AuthenticationRejection::Unavailable,
                    _ => AuthenticationRejection::InvalidCredentials,
                })?;
        if renewed.issuer() != self.identity.issuer()
            || renewed.subject() != self.identity.subject()
        {
            return Err(AuthenticationRejection::InvalidCredentials);
        }
        let remaining = renewed
            .expires_at()
            .duration_since(SystemTime::now())
            .map_err(|_| AuthenticationRejection::InvalidCredentials)?;
        let deadline = Instant::now()
            .checked_add(remaining)
            .ok_or(AuthenticationRejection::InvalidCredentials)?;
        self.identities
            .refresh_identity(self.client_id, renewed)
            .await
            .map_err(|_| AuthenticationRejection::Unavailable)?
            .map_err(|_| AuthenticationRejection::InvalidCredentials)?;
        self.expiry.send_replace(deadline);
        Ok(())
    }
}
