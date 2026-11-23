use super::{a_frame, a_publication_permission, a_publish, a_topic_id, an_access_token};
use protocol::{
    AuthenticationRejection, AuthenticationRequest, ClientProtocol, ClientSubscription, Frame,
    FrameCodec, Packet, PublicationPermissionRejection, PublishRejection, ReplyKind, ReplyOutcome,
    RequestId, SubscriptionRejection,
};

pub fn a_client_protocol() -> ClientProtocol {
    ClientProtocol::new(FrameCodec::default())
}

pub fn a_request_id() -> RequestId {
    a_frame().build().request_id
}

pub fn another_request_id() -> RequestId {
    RequestId(a_request_id().0 + 1)
}

pub fn encoded_frame(frame: Frame<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(frame, &mut bytes)
        .unwrap();
    bytes
}

pub fn requests_with_reply_kinds() -> [(Packet<'static>, ReplyKind); 8] {
    let permission = a_publication_permission();
    let subscription = ClientSubscription {
        client_id: permission.client_id,
        topic_id: permission.topic_id,
    };
    [
        (
            Packet::Authenticate(AuthenticationRequest::new(an_access_token())),
            ReplyKind::Authentication,
        ),
        (Packet::Publish(a_publish().build()), ReplyKind::Publication),
        (Packet::Subscribe(a_topic_id()), ReplyKind::Subscription),
        (Packet::Unsubscribe(a_topic_id()), ReplyKind::Unsubscription),
        (
            Packet::SubscribeClient(subscription),
            ReplyKind::ClientSubscription,
        ),
        (
            Packet::UnsubscribeClient(subscription),
            ReplyKind::ClientUnsubscription,
        ),
        (
            Packet::GrantPublication(permission),
            ReplyKind::PublicationGrant,
        ),
        (
            Packet::RevokePublication(permission),
            ReplyKind::PublicationRevocation,
        ),
    ]
}

pub fn accepted_replies() -> [(ReplyKind, Packet<'static>, ReplyOutcome); 8] {
    let client_id = a_publication_permission().client_id;
    [
        (
            ReplyKind::Authentication,
            Packet::AuthenticationAccepted(client_id),
            ReplyOutcome::Authenticated(client_id),
        ),
        (
            ReplyKind::Publication,
            Packet::PublishAccepted,
            ReplyOutcome::Accepted,
        ),
        (
            ReplyKind::Subscription,
            Packet::SubscribeAccepted,
            ReplyOutcome::Accepted,
        ),
        (
            ReplyKind::Unsubscription,
            Packet::UnsubscribeAccepted,
            ReplyOutcome::Accepted,
        ),
        (
            ReplyKind::ClientSubscription,
            Packet::ClientSubscribed,
            ReplyOutcome::Accepted,
        ),
        (
            ReplyKind::ClientUnsubscription,
            Packet::ClientUnsubscribed,
            ReplyOutcome::Accepted,
        ),
        (
            ReplyKind::PublicationGrant,
            Packet::PublicationGranted,
            ReplyOutcome::Accepted,
        ),
        (
            ReplyKind::PublicationRevocation,
            Packet::PublicationRevoked,
            ReplyOutcome::Accepted,
        ),
    ]
}

pub fn rejected_replies() -> [(ReplyKind, Packet<'static>, ReplyOutcome); 8] {
    let authentication = AuthenticationRejection::InvalidCredentials;
    let publication = PublishRejection::TopicQueueFull;
    let subscription = SubscriptionRejection::Unauthorized;
    let permission = PublicationPermissionRejection::ClientNotConnected;
    [
        (
            ReplyKind::Authentication,
            Packet::AuthenticationRejected(authentication),
            ReplyOutcome::AuthenticationRejected(authentication),
        ),
        (
            ReplyKind::Publication,
            Packet::PublishRejected(publication),
            ReplyOutcome::PublishRejected(publication),
        ),
        (
            ReplyKind::Subscription,
            Packet::SubscribeRejected(subscription),
            ReplyOutcome::SubscriptionRejected(subscription),
        ),
        (
            ReplyKind::Unsubscription,
            Packet::UnsubscribeRejected(subscription),
            ReplyOutcome::SubscriptionRejected(subscription),
        ),
        (
            ReplyKind::ClientSubscription,
            Packet::SubscribeClientRejected(subscription),
            ReplyOutcome::SubscriptionRejected(subscription),
        ),
        (
            ReplyKind::ClientUnsubscription,
            Packet::UnsubscribeClientRejected(subscription),
            ReplyOutcome::SubscriptionRejected(subscription),
        ),
        (
            ReplyKind::PublicationGrant,
            Packet::GrantPublicationRejected(permission),
            ReplyOutcome::PublicationPermissionRejected(permission),
        ),
        (
            ReplyKind::PublicationRevocation,
            Packet::RevokePublicationRejected(permission),
            ReplyOutcome::PublicationPermissionRejected(permission),
        ),
    ]
}
