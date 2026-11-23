use crate::request_handler::HandleRequestError;
use broker::{SubscriptionError, SubscriptionResult, SubscriptionSubmissionError};
use communication::SubscriptionRejection;

pub(super) fn response(
    result: Result<SubscriptionResult, SubscriptionSubmissionError>,
) -> Result<Result<(), SubscriptionRejection>, HandleRequestError> {
    match result {
        Ok(result) => Ok(result.map(|_| ()).map_err(subscription_rejection)),
        Err(SubscriptionSubmissionError::CommandQueueFull) => {
            Ok(Err(SubscriptionRejection::BrokerBusy))
        }
        Err(error) => Err(error.into()),
    }
}

fn subscription_rejection(error: SubscriptionError) -> SubscriptionRejection {
    match error {
        SubscriptionError::Unauthorized(_) => SubscriptionRejection::Unauthorized,
        SubscriptionError::ClientNotConnected(_) => SubscriptionRejection::ClientNotConnected,
        SubscriptionError::TopicNotRegistered(_) => SubscriptionRejection::TopicNotRegistered,
    }
}
