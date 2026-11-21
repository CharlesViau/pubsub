use crate::application::broker_task::Publish;
use crate::application::publisher::PublishSubmissionError;
use crate::application::subscriptions::SubscriptionSubmissionError;
use tokio::sync::mpsc::error::TrySendError;

pub(super) fn publish_submission_error(error: TrySendError<Publish>) -> PublishSubmissionError {
    match error {
        TrySendError::Full(_) => PublishSubmissionError::CommandQueueFull,
        TrySendError::Closed(_) => PublishSubmissionError::BrokerClosed,
    }
}

pub(super) fn subscription_submission_error<C>(
    error: TrySendError<C>,
) -> SubscriptionSubmissionError {
    match error {
        TrySendError::Full(_) => SubscriptionSubmissionError::CommandQueueFull,
        TrySendError::Closed(_) => SubscriptionSubmissionError::BrokerClosed,
    }
}

pub(super) fn command_reservation<P, C>(
    reservation: Result<P, TrySendError<()>>,
    command: C,
) -> Result<(P, C), TrySendError<C>> {
    match reservation {
        Ok(permit) => Ok((permit, command)),
        Err(TrySendError::Full(())) => Err(TrySendError::Full(command)),
        Err(TrySendError::Closed(())) => Err(TrySendError::Closed(command)),
    }
}
