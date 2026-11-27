use crate::reliability::message_reliability;
use crate::request_handler::HandleRequestError;
use broker::{
    ClientId, DispatchReport, Message, PublishError, PublishSubmissionError, RequestPublishError,
    RequestPublishResult, TopicId,
};
use communication::{DirectMessage, Publication, PublishRejection};

/// The message as the broker will route it. The handler encodes its delivery
/// before the broker sees it, so the sender and the topic set here are the
/// ones the broker stamps: the requester and, for a direct message, the
/// direct topic. Were they to differ, the broker would discard those bytes
/// and the delivery would be encoded again when it is sent.
pub(super) fn into_message(sender: ClientId, publication: Publication<'_>) -> Message {
    Message::new(
        TopicId(publication.topic_id.0),
        message_reliability(publication.reliability),
        publication.payload.to_vec(),
    )
    .with_sender(sender)
}

/// The broker replaces the topic with its direct-delivery topic.
pub(super) fn into_direct_message(sender: ClientId, message: DirectMessage<'_>) -> Message {
    Message::new(
        TopicId(communication::TopicId::DIRECT.0),
        message_reliability(message.reliability),
        message.payload.to_vec(),
    )
    .with_sender(sender)
}

pub(super) fn direct_response(
    submission: Result<Result<(), RequestPublishError>, PublishSubmissionError>,
) -> Result<Result<(), PublishRejection>, HandleRequestError> {
    match submission {
        Ok(result) => Ok(result.map_err(publish_rejection)),
        Err(PublishSubmissionError::CommandQueueFull(_)) => Ok(Err(PublishRejection::BrokerBusy)),
        Err(error) => Err(error.into()),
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
