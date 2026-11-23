use super::BrokerRequestError;
use crate::application::disconnections::DisconnectionSubmissionError;
use crate::application::publication_permissions::PermissionSubmissionError;
use crate::application::publisher::PublishSubmissionError;
use crate::application::subscriptions::SubscriptionSubmissionError;
use crate::application::topics::TopicSubmissionError;
use crate::commands::{Publish, RequestPublish, RequestSendToClient};
use tokio::sync::mpsc::error::TrySendError;

pub(super) fn publish_submission_error(
    error: BrokerRequestError<TrySendError<Publish>>,
) -> PublishSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(command)) => {
            PublishSubmissionError::CommandQueueFull(command.message)
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(command)) => {
            PublishSubmissionError::BrokerClosed(command.message)
        }
        BrokerRequestError::OutcomeUnknown => PublishSubmissionError::OutcomeUnknown,
    }
}

pub(super) fn request_publish_submission_error(
    error: BrokerRequestError<TrySendError<RequestPublish>>,
) -> PublishSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(command)) => {
            PublishSubmissionError::CommandQueueFull(command.message)
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(command)) => {
            PublishSubmissionError::BrokerClosed(command.message)
        }
        BrokerRequestError::OutcomeUnknown => PublishSubmissionError::OutcomeUnknown,
    }
}

pub(super) fn direct_message_submission_error(
    error: BrokerRequestError<TrySendError<RequestSendToClient>>,
) -> PublishSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(command)) => {
            PublishSubmissionError::CommandQueueFull(command.message)
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(command)) => {
            PublishSubmissionError::BrokerClosed(command.message)
        }
        BrokerRequestError::OutcomeUnknown => PublishSubmissionError::OutcomeUnknown,
    }
}

pub(super) fn topic_submission_error<C>(
    error: BrokerRequestError<TrySendError<C>>,
) -> TopicSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(_)) => {
            TopicSubmissionError::CommandQueueFull
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(_)) => {
            TopicSubmissionError::BrokerClosed
        }
        BrokerRequestError::OutcomeUnknown => TopicSubmissionError::OutcomeUnknown,
    }
}

pub(super) fn disconnection_submission_error<C>(
    error: BrokerRequestError<TrySendError<C>>,
) -> DisconnectionSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(_)) => {
            DisconnectionSubmissionError::CommandQueueFull
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(_)) => {
            DisconnectionSubmissionError::BrokerClosed
        }
        BrokerRequestError::OutcomeUnknown => DisconnectionSubmissionError::OutcomeUnknown,
    }
}

pub(super) fn permission_submission_error<C>(
    error: BrokerRequestError<TrySendError<C>>,
) -> PermissionSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(_)) => {
            PermissionSubmissionError::CommandQueueFull
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(_)) => {
            PermissionSubmissionError::BrokerClosed
        }
        BrokerRequestError::OutcomeUnknown => PermissionSubmissionError::OutcomeUnknown,
    }
}

pub(super) fn subscription_submission_error<C>(
    error: BrokerRequestError<TrySendError<C>>,
) -> SubscriptionSubmissionError {
    match error {
        BrokerRequestError::NotAdmitted(TrySendError::Full(_)) => {
            SubscriptionSubmissionError::CommandQueueFull
        }
        BrokerRequestError::NotAdmitted(TrySendError::Closed(_)) => {
            SubscriptionSubmissionError::BrokerClosed
        }
        BrokerRequestError::OutcomeUnknown => SubscriptionSubmissionError::OutcomeUnknown,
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
