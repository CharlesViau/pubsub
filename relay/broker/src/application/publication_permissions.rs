use crate::domain::client::ClientId;
use crate::domain::publication_errors::PublicationPermissionError;
use crate::domain::topic::TopicId;
use std::future::Future;

pub type PublicationPermissionResult = Result<bool, PublicationPermissionError>;

pub trait PublicationPermissionManager: Send + Sync {
    fn grant_publication(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<PublicationPermissionResult, PermissionSubmissionError>> + Send;

    fn revoke_publication(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<PublicationPermissionResult, PermissionSubmissionError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PermissionSubmissionError {
    #[error("broker command queue is full")]
    CommandQueueFull,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("the publication permission operation outcome is unknown")]
    OutcomeUnknown,
}
