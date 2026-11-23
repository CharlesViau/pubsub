use super::{BrokerHandle, submission_mapping};
use crate::application::disconnections::{
    ClientDisconnectionResult, ClientDisconnector, DisconnectionSubmissionError,
};
use crate::commands::RequestDisconnectClient;
use crate::domain::client::ClientId;

impl ClientDisconnector for BrokerHandle {
    async fn disconnect_client(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
    ) -> Result<ClientDisconnectionResult, DisconnectionSubmissionError> {
        self.try_request(RequestDisconnectClient {
            requester_id,
            client_id,
        })
        .await
        .map_err(submission_mapping::disconnection_submission_error)
    }
}
