use super::{BrokerHandle, mapper};
use crate::application::broker_task::{Subscribe, Unsubscribe};
use crate::application::subscriptions::{
    SubscriptionManager, SubscriptionResult, SubscriptionSubmissionError,
};
use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;

impl SubscriptionManager for BrokerHandle {
    async fn subscribe(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<SubscriptionResult, SubscriptionSubmissionError> {
        let response = self
            .try_send(Subscribe {
                client_id,
                topic_id,
            })
            .map_err(mapper::subscription_submission_error)?;

        response
            .await
            .map_err(|_| SubscriptionSubmissionError::OutcomeUnknown)
    }

    async fn unsubscribe(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<SubscriptionResult, SubscriptionSubmissionError> {
        let response = self
            .try_send(Unsubscribe {
                client_id,
                topic_id,
            })
            .map_err(mapper::subscription_submission_error)?;

        response
            .await
            .map_err(|_| SubscriptionSubmissionError::OutcomeUnknown)
    }
}
