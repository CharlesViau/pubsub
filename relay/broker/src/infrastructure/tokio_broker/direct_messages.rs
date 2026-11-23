use super::{BrokerHandle, submission_mapping};
use crate::application::direct_messages::{DirectMessageResult, DirectMessenger};
use crate::application::publisher::PublishSubmissionError;
use crate::commands::RequestSendToClient;
use crate::domain::client::ClientId;
use crate::domain::message::Message;

impl DirectMessenger for BrokerHandle {
    async fn send_to_client(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        message: Message,
    ) -> Result<DirectMessageResult, PublishSubmissionError> {
        self.try_request(RequestSendToClient {
            requester_id,
            client_id,
            message,
        })
        .await
        .map_err(submission_mapping::direct_message_submission_error)
    }
}
