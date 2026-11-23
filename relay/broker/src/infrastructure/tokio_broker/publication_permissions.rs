use super::{BrokerHandle, submission_mapping};
use crate::application::publication_permissions::{
    PermissionSubmissionError, PublicationPermissionManager, PublicationPermissionResult,
};
use crate::commands::{RequestGrantPublication, RequestRevokePublication};
use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;

impl PublicationPermissionManager for BrokerHandle {
    async fn grant_publication(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<PublicationPermissionResult, PermissionSubmissionError> {
        self.try_request(RequestGrantPublication {
            requester_id,
            client_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::permission_submission_error)
    }

    async fn revoke_publication(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<PublicationPermissionResult, PermissionSubmissionError> {
        self.try_request(RequestRevokePublication {
            requester_id,
            client_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::permission_submission_error)
    }
}
