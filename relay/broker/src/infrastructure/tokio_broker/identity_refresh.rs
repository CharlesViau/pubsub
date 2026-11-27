use super::{BrokerHandle, BrokerRequestError};
use crate::application::identity_refresh::{
    ClientIdentityRefresher, IdentityRefreshFuture, IdentityRefreshSubmissionError,
};
use crate::commands::RefreshClientIdentity;
use crate::domain::client::ClientId;
use authentication::AuthenticatedIdentity;

impl ClientIdentityRefresher for BrokerHandle {
    fn refresh_identity(
        &self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
    ) -> IdentityRefreshFuture<'_> {
        Box::pin(async move {
            self.request(RefreshClientIdentity {
                client_id,
                identity,
            })
            .await
            .map_err(|error| match error {
                BrokerRequestError::NotAdmitted(_) => IdentityRefreshSubmissionError::BrokerClosed,
                BrokerRequestError::OutcomeUnknown => {
                    IdentityRefreshSubmissionError::OutcomeUnknown
                }
            })
        })
    }
}
