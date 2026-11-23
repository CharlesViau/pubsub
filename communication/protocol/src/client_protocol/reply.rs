use super::{ProtocolError, validate_request_id};
use crate::{
    AuthenticationRejection, ClientId, DisconnectRejection, Frame, Packet,
    PublicationPermissionRejection, PublishRejection, RequestId, SubscriptionRejection,
    TopicRejection,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyKind {
    Authentication,
    Publication,
    Subscription,
    Unsubscription,
    ClientSubscription,
    ClientUnsubscription,
    PublicationGrant,
    PublicationRevocation,
    TopicCreation,
    TopicRemoval,
    ClientDisconnection,
}

impl ReplyKind {
    pub fn for_request(packet: Packet<'_>) -> Result<Self, ProtocolError> {
        match packet {
            Packet::Authenticate(_) => Ok(Self::Authentication),
            Packet::Publish(_) | Packet::SendToClient(_) => Ok(Self::Publication),
            Packet::Subscribe(_) => Ok(Self::Subscription),
            Packet::Unsubscribe(_) => Ok(Self::Unsubscription),
            Packet::SubscribeClient(_) => Ok(Self::ClientSubscription),
            Packet::UnsubscribeClient(_) => Ok(Self::ClientUnsubscription),
            Packet::GrantPublication(_) => Ok(Self::PublicationGrant),
            Packet::RevokePublication(_) => Ok(Self::PublicationRevocation),
            Packet::CreateTopic(_) => Ok(Self::TopicCreation),
            Packet::RemoveTopic(_) => Ok(Self::TopicRemoval),
            Packet::DisconnectClient(_) => Ok(Self::ClientDisconnection),
            _ => Err(ProtocolError::UnexpectedPacket),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReplyOutcome {
    Accepted,
    Authenticated(ClientId),
    AuthenticationRejected(AuthenticationRejection),
    PublishRejected(PublishRejection),
    SubscriptionRejected(SubscriptionRejection),
    PublicationPermissionRejected(PublicationPermissionRejection),
    TopicRejected(TopicRejection),
    DisconnectRejected(DisconnectRejection),
}

pub(super) fn validate_reply(
    frame: Frame<'_>,
    request_id: RequestId,
    expected: ReplyKind,
) -> Result<ReplyOutcome, ProtocolError> {
    validate_request_id(frame.request_id, request_id)?;
    match (expected, frame.packet) {
        (ReplyKind::Authentication, Packet::AuthenticationAccepted(client_id)) => {
            Ok(ReplyOutcome::Authenticated(client_id))
        }
        (ReplyKind::Publication, Packet::PublishAccepted)
        | (ReplyKind::Subscription, Packet::SubscribeAccepted)
        | (ReplyKind::Unsubscription, Packet::UnsubscribeAccepted)
        | (ReplyKind::ClientSubscription, Packet::ClientSubscribed)
        | (ReplyKind::ClientUnsubscription, Packet::ClientUnsubscribed)
        | (ReplyKind::PublicationGrant, Packet::PublicationGranted)
        | (ReplyKind::PublicationRevocation, Packet::PublicationRevoked)
        | (ReplyKind::TopicCreation, Packet::TopicCreated)
        | (ReplyKind::TopicRemoval, Packet::TopicRemoved)
        | (ReplyKind::ClientDisconnection, Packet::ClientDisconnected) => {
            Ok(ReplyOutcome::Accepted)
        }
        (ReplyKind::Authentication, Packet::AuthenticationRejected(reason))
        | (_, Packet::AuthenticationRejected(reason @ AuthenticationRejection::Required)) => {
            Ok(ReplyOutcome::AuthenticationRejected(reason))
        }
        (ReplyKind::Publication, Packet::PublishRejected(reason)) => {
            Ok(ReplyOutcome::PublishRejected(reason))
        }
        (ReplyKind::Subscription, Packet::SubscribeRejected(reason))
        | (ReplyKind::Unsubscription, Packet::UnsubscribeRejected(reason))
        | (ReplyKind::ClientSubscription, Packet::SubscribeClientRejected(reason))
        | (ReplyKind::ClientUnsubscription, Packet::UnsubscribeClientRejected(reason)) => {
            Ok(ReplyOutcome::SubscriptionRejected(reason))
        }
        (ReplyKind::PublicationGrant, Packet::GrantPublicationRejected(reason))
        | (ReplyKind::PublicationRevocation, Packet::RevokePublicationRejected(reason)) => {
            Ok(ReplyOutcome::PublicationPermissionRejected(reason))
        }
        (ReplyKind::TopicCreation, Packet::CreateTopicRejected(reason))
        | (ReplyKind::TopicRemoval, Packet::RemoveTopicRejected(reason)) => {
            Ok(ReplyOutcome::TopicRejected(reason))
        }
        (ReplyKind::ClientDisconnection, Packet::DisconnectClientRejected(reason)) => {
            Ok(ReplyOutcome::DisconnectRejected(reason))
        }
        _ => Err(ProtocolError::UnexpectedPacket),
    }
}
