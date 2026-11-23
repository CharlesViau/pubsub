use serde::{Deserialize, Serialize};

/// Why the relay refused to disconnect a client on a service's request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DisconnectRejection {
    /// The requester is not a service, or the client is not a player.
    Unauthorized,
    /// The client is no longer connected to this relay.
    ClientNotConnected,
    BrokerBusy,
}
