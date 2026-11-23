use crate::reliability::message_reliability;
use crate::request_handler::HandleRequestError;
use broker::{
    BrokerRequestError, ClientId, DispatchReport, Message, PublishError, PublishSubmissionError,
    RequestPublishError, RequestPublishResult, TopicId,
};
use communication::{DirectMessage, Publication, PublishRejection};
use tokio::sync::mpsc::error::TrySendError;

pub(super) fn into_message(sender: ClientId, publication: Publication<'_>) -> Message {
    Message {
        topic_id: TopicId(publication.topic_id.0),
        sender: Some(sender),
        wire_frame: Default::default(),
        reliability: message_reliability(publication.reliability),
        payload: publication.payload.to_vec(),
    }
}

/// The broker replaces the topic with its direct-delivery topic.
pub(super) fn into_direct_message(sender: ClientId, message: DirectMessage<'_>) -> Message {
    Message {
        topic_id: TopicId(communication::TopicId::DIRECT.0),
        sender: Some(sender),
        wire_frame: Default::default(),
        reliability: message_reliability(message.reliability),
        payload: message.payload.to_vec(),
    }
}

pub(super) fn direct_response<C>(
    submission: Result<Result<(), RequestPublishError>, BrokerRequestError<TrySendError<C>>>,
) -> Result<Result<(), PublishRejection>, HandleRequestError> {
    match submission {
        Ok(result) => Ok(result.map_err(publish_rejection)),
        Err(BrokerRequestError::NotAdmitted(TrySendError::Full(_))) => {
            Ok(Err(PublishRejection::BrokerBusy))
        }
        Err(BrokerRequestError::NotAdmitted(TrySendError::Closed(_))) => {
            Err(HandleRequestError::BrokerClosed)
        }
        Err(BrokerRequestError::OutcomeUnknown) => Err(HandleRequestError::ReplyLost),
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
