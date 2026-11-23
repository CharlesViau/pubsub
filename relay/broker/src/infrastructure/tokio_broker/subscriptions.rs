use super::{BrokerHandle, submission_mapping};
use crate::application::subscriptions::{
    SubscriptionManager, SubscriptionResult, SubscriptionSubmissionError,
};
use crate::commands::{
    RequestSubscribe, RequestSubscribeClient, RequestUnsubscribe, RequestUnsubscribeClient,
};
use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;

impl SubscriptionManager for BrokerHandle {
    async fn subscribe(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<SubscriptionResult, SubscriptionSubmissionError> {
        self.try_request(RequestSubscribe {
            client_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::subscription_submission_error)
    }

    async fn unsubscribe(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<SubscriptionResult, SubscriptionSubmissionError> {
        self.try_request(RequestUnsubscribe {
            client_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::subscription_submission_error)
    }

    async fn subscribe_client(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<SubscriptionResult, SubscriptionSubmissionError> {
        self.try_request(RequestSubscribeClient {
            requester_id,
            client_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::subscription_submission_error)
    }

    async fn unsubscribe_client(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<SubscriptionResult, SubscriptionSubmissionError> {
        self.try_request(RequestUnsubscribeClient {
            requester_id,
            client_id,
            topic_id,
        })
        .await
        .map_err(submission_mapping::subscription_submission_error)
    }
}
