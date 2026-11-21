use super::notifications::DeliveryNotifications;
use crate::Broker;
use crate::application::broker_task::{BrokerCommand, Publish};
use crate::application::publisher::{MessagePublisher, PublishResult, PublishSubmissionError};
use crate::domain::message::Message;
use crate::infrastructure::tokio_broker::BrokerHandle;
use tokio::sync::mpsc::error::TrySendError;

#[derive(Clone)]
pub(super) struct NotifyingPublisher {
    handle: BrokerHandle,
    notifications: DeliveryNotifications,
}

impl NotifyingPublisher {
    pub(super) fn new(handle: BrokerHandle, notifications: DeliveryNotifications) -> Self {
        Self {
            handle,
            notifications,
        }
    }
}

impl MessagePublisher for NotifyingPublisher {
    async fn publish(&self, message: Message) -> Result<PublishResult, PublishSubmissionError> {
        let response = self
            .handle
            .try_send(NotifyingPublish {
                publication: Publish { message },
                notifications: self.notifications.clone(),
            })
            .map_err(submission_error)?;
        response
            .await
            .map_err(|_| PublishSubmissionError::OutcomeUnknown)
    }
}

struct NotifyingPublish {
    publication: Publish,
    notifications: DeliveryNotifications,
}

impl BrokerCommand for NotifyingPublish {
    type Output = PublishResult;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        let result = self.publication.execute(broker);
        if let Ok(reports) = &result {
            self.notifications.notify(reports);
        }
        result
    }
}

fn submission_error(error: TrySendError<NotifyingPublish>) -> PublishSubmissionError {
    match error {
        TrySendError::Full(_) => PublishSubmissionError::CommandQueueFull,
        TrySendError::Closed(_) => PublishSubmissionError::BrokerClosed,
    }
}
