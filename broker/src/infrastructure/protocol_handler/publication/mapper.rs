use crate::application::publisher::PublishResult;
use crate::domain::client_registry::DispatchReport;
use crate::domain::message::{Message, Reliability};
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::PublishError;
use protocol::{Frame, Packet, PublishRejection, RequestId};

pub(super) fn into_message(publication: protocol::Publish<'_>) -> Message {
    Message {
        topic_id: TopicId(publication.topic_id.0),
        reliability: reliability(publication.reliability),
        payload: publication.payload.to_vec(),
    }
}

fn reliability(value: protocol::Reliability) -> Reliability {
    match value {
        protocol::Reliability::Reliable => Reliability::Reliable,
        protocol::Reliability::Unreliable => Reliability::Unreliable,
    }
}

pub(super) fn response(
    request_id: RequestId,
    result: PublishResult,
) -> (Frame<'static>, Vec<DispatchReport>) {
    let (packet, reports) = match result {
        Ok(reports) => (Packet::PublishAccepted, reports),
        Err(PublishError::TopicNotRegistered(_)) => (
            Packet::PublishRejected(PublishRejection::TopicNotRegistered),
            Vec::new(),
        ),
        Err(PublishError::TopicQueueFull(_)) => (
            Packet::PublishRejected(PublishRejection::TopicQueueFull),
            Vec::new(),
        ),
    };
    (Frame { request_id, packet }, reports)
}
