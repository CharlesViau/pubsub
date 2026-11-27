use crate::domain::client::ClientId;
use crate::domain::identity_refresh_error::IdentityRefreshError;
use authentication::AuthenticatedIdentity;
use std::future::Future;
use std::pin::Pin;

pub type IdentityRefreshResult = Result<(), IdentityRefreshError>;
pub type IdentityRefreshFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<IdentityRefreshResult, IdentityRefreshSubmissionError>>
            + Send
            + 'a,
    >,
>;

/// Updates an admitted player's identity without choosing the broker runtime.
/// The boxed future keeps this infrequent session operation object-safe.
pub trait ClientIdentityRefresher: Send + Sync {
    fn refresh_identity(
        &self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
    ) -> IdentityRefreshFuture<'_>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IdentityRefreshSubmissionError {
    #[error("broker is closed")]
    BrokerClosed,
    #[error("the identity refresh outcome is unknown")]
    OutcomeUnknown,
}
