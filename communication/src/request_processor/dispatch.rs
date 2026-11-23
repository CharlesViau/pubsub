use super::{RequestHandler, RequestProcessingError};
use crate::PublishRejection;
use protocol::Packet;

pub(super) struct Response<PublicationOutput> {
    pub packet: Packet<'static>,
    pub publication: Option<PublicationOutput>,
}

pub(super) async fn respond<Handler: RequestHandler>(
    handler: &Handler,
    packet: Packet<'_>,
) -> Result<Response<Handler::PublicationOutput>, Handler::Error> {
    let response = match packet {
        Packet::Publish(publication) => publication_response(handler.publish(publication).await?),
        Packet::Subscribe(topic) => acknowledge(
            handler.subscribe(topic).await?,
            Packet::SubscribeAccepted,
            Packet::SubscribeRejected,
        ),
        Packet::Unsubscribe(topic) => acknowledge(
            handler.unsubscribe(topic).await?,
            Packet::UnsubscribeAccepted,
            Packet::UnsubscribeRejected,
        ),
        Packet::SubscribeClient(target) => acknowledge(
            handler
                .subscribe_client(target.client_id, target.topic_id)
                .await?,
            Packet::ClientSubscribed,
            Packet::SubscribeClientRejected,
        ),
        Packet::UnsubscribeClient(target) => acknowledge(
            handler
                .unsubscribe_client(target.client_id, target.topic_id)
                .await?,
            Packet::ClientUnsubscribed,
            Packet::UnsubscribeClientRejected,
        ),
        Packet::GrantPublication(target) => acknowledge(
            handler
                .grant_publication(target.client_id, target.topic_id)
                .await?,
            Packet::PublicationGranted,
            Packet::GrantPublicationRejected,
        ),
        Packet::RevokePublication(target) => acknowledge(
            handler
                .revoke_publication(target.client_id, target.topic_id)
                .await?,
            Packet::PublicationRevoked,
            Packet::RevokePublicationRejected,
        ),
        _ => return Err(RequestProcessingError::UnexpectedRequest.into()),
    };
    Ok(response)
}

fn publication_response<Output>(result: Result<Output, PublishRejection>) -> Response<Output> {
    match result {
        Ok(publication) => Response {
            packet: Packet::PublishAccepted,
            publication: Some(publication),
        },
        Err(reason) => Response {
            packet: Packet::PublishRejected(reason),
            publication: None,
        },
    }
}

fn acknowledge<Output, Rejection>(
    result: Result<(), Rejection>,
    accepted: Packet<'static>,
    rejected: impl FnOnce(Rejection) -> Packet<'static>,
) -> Response<Output> {
    Response {
        packet: result.map_or_else(rejected, |()| accepted),
        publication: None,
    }
}
