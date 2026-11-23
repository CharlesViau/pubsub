use super::{BrokerHandle, submission_mapping};
use crate::application::topics::{
    TopicCreationResult, TopicManager, TopicRemovalResult, TopicSubmissionError,
};
use crate::commands::{RequestCreateTopic, RequestRemoveTopic};
use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;

impl TopicManager for BrokerHandle {
    async fn create_topic(
        &self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> Result<TopicCreationResult, TopicSubmissionError> {
        self.try_request(RequestCreateTopic {
            requester_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::topic_submission_error)
    }

    async fn remove_topic(
        &self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> Result<TopicRemovalResult, TopicSubmissionError> {
        self.try_request(RequestRemoveTopic {
            requester_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::topic_submission_error)
    }
}
