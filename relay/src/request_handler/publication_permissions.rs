use crate::request_handler::HandleRequestError;
use broker::{PermissionSubmissionError, PublicationPermissionError, PublicationPermissionResult};
use communication::PublicationPermissionRejection;

pub(super) fn response(
    result: Result<PublicationPermissionResult, PermissionSubmissionError>,
) -> Result<Result<(), PublicationPermissionRejection>, HandleRequestError> {
    match result {
        Ok(result) => Ok(result.map(|_| ()).map_err(rejection)),
        Err(PermissionSubmissionError::CommandQueueFull) => {
            Ok(Err(PublicationPermissionRejection::BrokerBusy))
        }
        Err(error) => Err(error.into()),
    }
}

fn rejection(error: PublicationPermissionError) -> PublicationPermissionRejection {
    match error {
        PublicationPermissionError::Unauthorized(_) => PublicationPermissionRejection::Unauthorized,
        PublicationPermissionError::ClientNotConnected(_) => {
            PublicationPermissionRejection::ClientNotConnected
        }
        PublicationPermissionError::TopicNotRegistered(_) => {
            PublicationPermissionRejection::TopicNotRegistered
        }
    }
}
