use crate::domain::client_registry::DispatchReport;
use crate::domain::message::Message;
use crate::domain::topic_registry::PublishError;
use std::future::Future;

pub type PublishResult = Result<Vec<DispatchReport>, PublishError>;

pub trait MessagePublisher: Send + Sync {
    fn publish(
        &self,
        message: Message,
    ) -> impl Future<Output = Result<PublishResult, PublishSubmissionError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PublishSubmissionError {
    #[error("broker command queue is full")]
    CommandQueueFull,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("the publication outcome is unknown")]
    OutcomeUnknown,
}
