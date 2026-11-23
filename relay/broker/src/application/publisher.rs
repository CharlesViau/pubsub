use crate::domain::client::ClientId;
use crate::domain::client_registry::DispatchReport;
use crate::domain::message::Message;
use crate::domain::publication_errors::RequestPublishError;
use crate::domain::topic_registry::PublishError;
use std::future::Future;

pub type PublishResult = Result<Vec<DispatchReport>, PublishError>;
pub type RequestPublishResult = Result<Vec<DispatchReport>, RequestPublishError>;

pub trait PublicationRequester: Send + Sync {
    fn request_publish(
        &self,
        client_id: ClientId,
        message: Message,
    ) -> impl Future<Output = Result<RequestPublishResult, PublishSubmissionError>> + Send;
}

pub trait MessagePublisher: Send + Sync {
    fn publish(
        &self,
        message: Message,
    ) -> impl Future<Output = Result<PublishResult, PublishSubmissionError>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum PublishSubmissionError {
    #[error("broker command queue is full")]
    CommandQueueFull(Message),
    #[error("broker is closed")]
    BrokerClosed(Message),
    #[error("the publication outcome is unknown")]
    OutcomeUnknown,
}
