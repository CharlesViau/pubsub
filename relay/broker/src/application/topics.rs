use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;
use crate::domain::topic_management_error::TopicManagementError;
use std::future::Future;

/// Whether the topic was newly created.
pub type TopicCreationResult = Result<bool, TopicManagementError>;
pub type TopicRemovalResult = Result<(), TopicManagementError>;

/// Creates and removes topics at runtime on behalf of a requesting client.
pub trait TopicManager: Send + Sync {
    fn create_topic(
        &self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<TopicCreationResult, TopicSubmissionError>> + Send;

    fn remove_topic(
        &self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<TopicRemovalResult, TopicSubmissionError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TopicSubmissionError {
    #[error("broker command queue is full")]
    CommandQueueFull,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("the topic operation outcome is unknown")]
    OutcomeUnknown,
}
