//! Hand-written wire bytes for the operations added in protocol version 9.

use protocol::{
    ClientId, ConnectedClient, Delivery, DirectMessage, DisconnectReason, Frame, Packet,
    PresenceEvent, PublishRejection, Reliability, RequestId, TopicId, TopicRejection,
};

pub const A_DIRECT_PAYLOAD: &[u8] = b"hi";

pub fn runtime_operation_wire_cases() -> [(Frame<'static>, Vec<u8>); 9] {
    let request = |packet| Frame {
        request_id: RequestId(1),
        packet,
    };
    [
        (
            request(Packet::CreateTopic(TopicId(300))),
            vec![0, 5, 9, 1, 26, 172, 2],
        ),
        (request(Packet::TopicCreated), vec![0, 3, 9, 1, 27]),
        (
            request(Packet::CreateTopicRejected(TopicRejection::Reserved)),
            vec![0, 4, 9, 1, 28, 3],
        ),
        (
            request(Packet::RemoveTopic(TopicId(300))),
            vec![0, 5, 9, 1, 29, 172, 2],
        ),
        (request(Packet::TopicRemoved), vec![0, 3, 9, 1, 30]),
        (
            request(Packet::RemoveTopicRejected(
                TopicRejection::TopicNotRegistered,
            )),
            vec![0, 4, 9, 1, 31, 5],
        ),
        (
            request(Packet::SendToClient(DirectMessage {
                client_id: ClientId(42),
                reliability: Reliability::Reliable,
                payload: A_DIRECT_PAYLOAD,
            })),
            vec![0, 8, 9, 1, 25, 42, 0, 2, b'h', b'i'],
        ),
        (
            request(Packet::PublishRejected(PublishRejection::RateLimited)),
            vec![0, 4, 9, 1, 2, 5],
        ),
        (
            Frame::delivery(Delivery::new(TopicId(1), A_DIRECT_PAYLOAD).sent_by(ClientId(300))),
            vec![0, 10, 9, 0, 9, 1, 172, 2, 0, 2, b'h', b'i'],
        ),
    ]
}

pub fn presence_wire_cases() -> [(PresenceEvent<'static>, Vec<u8>); 2] {
    [
        (
            PresenceEvent::Connected(ConnectedClient {
                client_id: ClientId(42),
                issuer: "iss",
                subject: "sub",
                expires_at_unix_seconds: 300,
            }),
            vec![0, 42, 3, b'i', b's', b's', 3, b's', b'u', b'b', 172, 2],
        ),
        (
            PresenceEvent::Disconnected {
                client_id: ClientId(42),
                reason: DisconnectReason::ResynchronizationRequired,
            },
            vec![1, 42, 1],
        ),
    ]
}
