use crate::reliability::message_reliability;
use crate::request_handler::HandleRequestError;
use broker::{
    DispatchReport, Message, PublishError, PublishSubmissionError, RequestPublishError,
    RequestPublishResult, TopicId,
};
use communication::{Publication, PublishRejection};

pub(super) fn into_message(publication: Publication<'_>) -> Message {
    Message {
        topic_id: TopicId(publication.topic_id.0),
        reliability: message_reliability(publication.reliability),
        payload: publication.payload.to_vec(),
    }
}

pub(super) fn response(
    submission: Result<RequestPublishResult, PublishSubmissionError>,
) -> Result<Result<Vec<DispatchReport>, PublishRejection>, HandleRequestError> {
    match submission {
        Ok(result) => Ok(result.map_err(publish_rejection)),
        Err(PublishSubmissionError::CommandQueueFull(_)) => Ok(Err(PublishRejection::BrokerBusy)),
        Err(error) => Err(error.into()),
    }
}

fn publish_rejection(error: RequestPublishError) -> PublishRejection {
    match error {
        RequestPublishError::Unauthorized { .. } => PublishRejection::Unauthorized,
        RequestPublishError::ClientNotConnected { .. } => PublishRejection::ClientNotConnected,
        RequestPublishError::Publish(PublishError::TopicNotRegistered(_)) => {
            PublishRejection::TopicNotRegistered
        }
        RequestPublishError::Publish(PublishError::TopicQueueFull(_)) => {
            PublishRejection::TopicQueueFull
        }
    }
}
