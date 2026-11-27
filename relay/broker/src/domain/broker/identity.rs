use super::Broker;
use crate::domain::client::ClientId;
use crate::domain::identity_refresh_error::IdentityRefreshError;
use authentication::AuthenticatedIdentity;

impl Broker {
    pub fn refresh_client_identity(
        &mut self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
    ) -> Result<(), IdentityRefreshError> {
        self.clients.refresh_identity(client_id, identity)
    }
}
