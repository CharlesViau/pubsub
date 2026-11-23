use crate::domain::client::ClientId;

/// Why a client was not disconnected on a service's request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ClientDisconnectionError {
    #[error("client {0:?} is not authorized to disconnect clients")]
    Unauthorized(ClientId),
    #[error("client {0:?} is not connected")]
    ClientNotConnected(ClientId),
    #[error("client {0:?} is not a player and cannot be disconnected on request")]
    NotAPlayer(ClientId),
}
