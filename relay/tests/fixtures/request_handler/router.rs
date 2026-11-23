use super::subscriptions::a_subscribe_request;
use super::{BrokerRequestProcessor, request_processor};
use super::{a_publish_request, a_request_id, another_request_id};
use crate::fixtures::authentication::ACCESS_TOKEN;
use crate::fixtures::broker::{BrokerBuilder, a_service_broker};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::payload::a_payload;
use crate::fixtures::topic::a_topic_id;
use broker::{Broker, RunningBroker};
use protocol::{
    AuthenticationRejection, AuthenticationRequest, Delivery, Frame, FrameCodec, Packet,
    PublicationPermissionRejection, PublishRejection, Reliability, SubscriptionRejection,
};

pub fn a_request_handler() -> (BrokerRequestProcessor, RunningBroker) {
    request_handler_for(
        a_service_broker()
            .without_messages()
            .without_subscriptions(),
    )
}

pub fn a_request_handler_with_a_subscribed_observer() -> (BrokerRequestProcessor, RunningBroker) {
    request_handler_for(
        a_service_broker()
            .without_messages()
            .without_subscriptions()
            .with_connected_client(another_client_id())
            .with_subscription(another_client_id(), a_topic_id()),
    )
}

fn request_handler_for(broker: BrokerBuilder) -> (BrokerRequestProcessor, RunningBroker) {
    let running = a_broker_task().with_broker(broker).build_running();
    let handler = request_processor(running.handle().clone(), a_client_id());
    (handler, running)
}

pub fn observe_router_broker(broker: &mut Broker) -> ([bool; 2], bool, [bool; 2]) {
    let empty_mailboxes = [a_client_id(), another_client_id()]
        .map(|id| broker.take_next_message_for_client(id).unwrap().is_none());
    let no_pending_publication = broker
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .is_none();
    let subscriptions = [a_client_id(), another_client_id()]
        .map(|id| broker.unsubscribe(id, a_topic_id()).unwrap());
    (empty_mailboxes, no_pending_publication, subscriptions)
}

pub fn nonoperational_router_frames() -> Vec<(Packet<'static>, Vec<u8>)> {
    [
        Packet::Authenticate(AuthenticationRequest::new(ACCESS_TOKEN)),
        Packet::AuthenticationAccepted(protocol::ClientId(a_client_id().0)),
        Packet::AuthenticationRejected(AuthenticationRejection::Required),
        Packet::PublishAccepted,
        Packet::PublishRejected(PublishRejection::TopicNotRegistered),
        Packet::SubscribeAccepted,
        Packet::SubscribeRejected(SubscriptionRejection::Unauthorized),
        Packet::UnsubscribeAccepted,
        Packet::UnsubscribeRejected(SubscriptionRejection::Unauthorized),
        Packet::PublicationGranted,
        Packet::GrantPublicationRejected(PublicationPermissionRejection::Unauthorized),
        Packet::PublicationRevoked,
        Packet::RevokePublicationRejected(PublicationPermissionRejection::Unauthorized),
        Packet::ClientSubscribed,
        Packet::SubscribeClientRejected(SubscriptionRejection::Unauthorized),
        Packet::ClientUnsubscribed,
        Packet::UnsubscribeClientRejected(SubscriptionRejection::Unauthorized),
        Packet::Delivery(Delivery {
            topic_id: protocol::TopicId(a_topic_id().0),
            reliability: Reliability::Reliable,
            payload: a_payload(),
        }),
    ]
    .into_iter()
    .map(|packet| {
        let mut input = Vec::new();
        FrameCodec::default()
            .encode_into(
                Frame {
                    request_id: a_request_id(),
                    packet,
                },
                &mut input,
            )
            .unwrap();
        (packet, input)
    })
    .collect()
}
pub fn a_subscription_followed_by_a_publication() -> Vec<u8> {
    [
        a_subscribe_request().build(),
        a_publish_request()
            .with_request_id(another_request_id())
            .build(),
    ]
    .concat()
}
