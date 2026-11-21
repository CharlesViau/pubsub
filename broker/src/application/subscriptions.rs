use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::error::TopicLookupError;
use std::future::Future;

pub type SubscriptionResult = Result<bool, TopicLookupError>;

pub trait SubscriptionManager: Send + Sync {
    fn subscribe(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<SubscriptionResult, SubscriptionSubmissionError>> + Send;

    fn unsubscribe(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<SubscriptionResult, SubscriptionSubmissionError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SubscriptionSubmissionError {
    #[error("broker command queue is full")]
    CommandQueueFull,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("the subscription operation outcome is unknown")]
    OutcomeUnknown,
}
