use super::{BrokerHandle, mapper};
use crate::application::broker_task::Publish;
use crate::application::publisher::{MessagePublisher, PublishResult, PublishSubmissionError};
use crate::domain::message::Message;

impl MessagePublisher for BrokerHandle {
    async fn publish(&self, message: Message) -> Result<PublishResult, PublishSubmissionError> {
        let response = self
            .try_send(Publish { message })
            .map_err(mapper::publish_submission_error)?;

        response
            .await
            .map_err(|_| PublishSubmissionError::OutcomeUnknown)
    }
}
