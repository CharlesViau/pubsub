use crate::application::publisher::PublishSubmissionError;
use crate::domain::client::ClientId;
use crate::domain::message::Message;
use crate::domain::publication_errors::RequestPublishError;
use std::future::Future;

pub type DirectMessageResult = Result<(), RequestPublishError>;

/// Delivers a message to one connected client on behalf of a requester.
pub trait DirectMessenger: Send + Sync {
    fn send_to_client(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        message: Message,
    ) -> impl Future<Output = Result<DirectMessageResult, PublishSubmissionError>> + Send;
}
