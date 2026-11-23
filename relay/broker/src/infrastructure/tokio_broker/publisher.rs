use super::{BrokerHandle, submission_mapping};
use crate::application::publisher::{
    MessagePublisher, PublicationRequester, PublishResult, PublishSubmissionError,
    RequestPublishResult,
};
use crate::commands::{Publish, RequestPublish};
use crate::domain::client::ClientId;
use crate::domain::message::Message;

impl MessagePublisher for BrokerHandle {
    async fn publish(&self, message: Message) -> Result<PublishResult, PublishSubmissionError> {
        self.try_request(Publish { message })
            .await
            .map_err(submission_mapping::publish_submission_error)
    }
}

impl PublicationRequester for BrokerHandle {
    async fn request_publish(
        &self,
        client_id: ClientId,
        message: Message,
    ) -> Result<RequestPublishResult, PublishSubmissionError> {
        self.try_request(RequestPublish { client_id, message })
            .await
            .map_err(submission_mapping::request_publish_submission_error)
    }
}
