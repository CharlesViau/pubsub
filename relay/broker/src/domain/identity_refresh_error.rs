use crate::domain::client::ClientId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IdentityRefreshError {
    #[error("client {0:?} is not connected")]
    ClientNotConnected(ClientId),
    #[error("the renewed identity does not match client {0:?}")]
    IdentityMismatch(ClientId),
}
