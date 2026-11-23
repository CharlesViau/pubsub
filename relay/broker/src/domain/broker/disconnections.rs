//! Players a service asks the broker to disconnect.

use super::*;

impl Broker {
    /// Disconnects a player because a service asked for it: a ban, or the
    /// same account signing in somewhere else.
    ///
    /// The player's connection is closed with a reason of its own, so the
    /// player can tell it apart from a network failure, and presence
    /// subscribers are told the same reason.
    pub fn request_disconnect_client(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
    ) -> Result<(), ClientDisconnectionError> {
        self.clients
            .authorize_client_disconnection(requester_id, client_id)?;
        self.disconnect_with_reason(client_id, ClientDisconnectReason::DisconnectedByService);
        Ok(())
    }
}
