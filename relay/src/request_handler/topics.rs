use crate::request_handler::HandleRequestError;
use broker::{BrokerRequestError, TopicManagementError};
use communication::TopicRejection;
use tokio::sync::mpsc::error::TrySendError;

pub(super) fn response<Output, C>(
    submission: Result<Result<Output, TopicManagementError>, BrokerRequestError<TrySendError<C>>>,
) -> Result<Result<(), TopicRejection>, HandleRequestError> {
    match submission {
        Ok(result) => Ok(result.map(|_| ()).map_err(rejection)),
        Err(BrokerRequestError::NotAdmitted(TrySendError::Full(_))) => {
            Ok(Err(TopicRejection::BrokerBusy))
        }
        Err(BrokerRequestError::NotAdmitted(TrySendError::Closed(_))) => {
            Err(HandleRequestError::BrokerClosed)
        }
        Err(BrokerRequestError::OutcomeUnknown) => Err(HandleRequestError::ReplyLost),
    }
}

fn rejection(error: TopicManagementError) -> TopicRejection {
    match error {
        TopicManagementError::Unauthorized(_) => TopicRejection::Unauthorized,
        TopicManagementError::ClientNotConnected(_) => TopicRejection::ClientNotConnected,
        TopicManagementError::Reserved(_) => TopicRejection::Reserved,
        TopicManagementError::TopicLimitReached => TopicRejection::TopicLimitReached,
        TopicManagementError::TopicNotRegistered(_) => TopicRejection::TopicNotRegistered,
    }
}
