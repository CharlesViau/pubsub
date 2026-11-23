use crate::{
    ClientId, ClientSubscription, DirectMessage, Frame, FrameCodec, Packet, PublicationPermission,
    Publish, Reliability, RequestId, TopicId,
};

pub fn minimum_server_frame_length() -> usize {
    let permission = PublicationPermission {
        client_id: ClientId(u64::MAX),
        topic_id: TopicId(u32::MAX),
    };
    let subscription = ClientSubscription {
        client_id: ClientId(u64::MAX),
        topic_id: TopicId(u32::MAX),
    };
    [
        Packet::Publish(Publish {
            topic_id: TopicId(u32::MAX),
            reliability: Reliability::Reliable,
            payload: &[],
        }),
        Packet::GrantPublication(permission),
        Packet::RevokePublication(permission),
        Packet::SubscribeClient(subscription),
        Packet::UnsubscribeClient(subscription),
        Packet::AuthenticationAccepted(ClientId(u64::MAX)),
        Packet::SendToClient(DirectMessage {
            client_id: ClientId(u64::MAX),
            reliability: Reliability::Reliable,
            payload: &[],
        }),
        Packet::CreateTopic(TopicId(u32::MAX)),
        Packet::RemoveTopic(TopicId(u32::MAX)),
        Packet::DisconnectClient(ClientId(u64::MAX)),
    ]
    .into_iter()
    .map(frame_length_with_maximum_request_id)
    .max()
    .expect("the required frames are nonempty")
}

fn frame_length_with_maximum_request_id(packet: Packet<'_>) -> usize {
    let frame = Frame {
        request_id: RequestId(u64::MAX),
        packet,
    };
    let mut encoded = Vec::new();
    FrameCodec::default()
        .encode_into(frame, &mut encoded)
        .expect("a required frame with maximum identifiers is encodable");
    encoded.len()
}
