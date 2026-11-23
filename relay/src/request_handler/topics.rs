use crate::request_handler::HandleRequestError;
use broker::{TopicManagementError, TopicSubmissionError};
use communication::TopicRejection;

pub(super) fn response<Output>(
    result: Result<Result<Output, TopicManagementError>, TopicSubmissionError>,
) -> Result<Result<(), TopicRejection>, HandleRequestError> {
    match result {
        Ok(result) => Ok(result.map(|_| ()).map_err(rejection)),
        Err(TopicSubmissionError::CommandQueueFull) => Ok(Err(TopicRejection::BrokerBusy)),
        Err(error) => Err(error.into()),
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
