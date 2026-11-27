//! Hand-written wire bytes for the operations added in protocol versions 9,
//! 10 and 12.

use protocol::{
    ClientId, ConnectedClient, Delivery, DirectMessage, DisconnectReason, DisconnectRejection,
    Frame, Packet, PresenceEvent, PublishRejection, Reliability, RequestId, TopicId,
    TopicRejection,
};

pub const A_DIRECT_PAYLOAD: &[u8] = b"hi";
pub const A_PLAYER: ClientId = ClientId(42);

pub fn runtime_operation_wire_cases() -> [(Frame<'static>, Vec<u8>); 10] {
    let request = |packet| Frame {
        request_id: RequestId(1),
        packet,
    };
    [
        (
            request(Packet::CreateTopic(TopicId(300))),
            vec![0, 5, 12, 1, 26, 172, 2],
        ),
        (request(Packet::TopicCreated), vec![0, 3, 12, 1, 27]),
        (
            request(Packet::CreateTopicRejected(TopicRejection::Reserved)),
            vec![0, 4, 12, 1, 28, 3],
        ),
        (
            request(Packet::RemoveTopic(TopicId(300))),
            vec![0, 5, 12, 1, 29, 172, 2],
        ),
        (request(Packet::TopicRemoved), vec![0, 3, 12, 1, 30]),
        (
            request(Packet::RemoveTopicRejected(
                TopicRejection::TopicNotRegistered,
            )),
            vec![0, 4, 12, 1, 31, 5],
        ),
        (
            request(Packet::SendToClient(DirectMessage {
                client_id: ClientId(42),
                reliability: Reliability::Reliable,
                payload: A_DIRECT_PAYLOAD,
            })),
            vec![0, 8, 12, 1, 25, 42, 0, 2, b'h', b'i'],
        ),
        (
            request(Packet::PublishRejected(PublishRejection::RateLimited)),
            vec![0, 4, 12, 1, 2, 5],
        ),
        // Added in version 12.
        (
            request(Packet::PublishRejected(PublishRejection::TooLarge)),
            vec![0, 4, 12, 1, 2, 6],
        ),
        (
            Frame::delivery(Delivery::new(TopicId(1), A_DIRECT_PAYLOAD).sent_by(ClientId(300))),
            vec![0, 10, 12, 0, 9, 1, 172, 2, 0, 2, b'h', b'i'],
        ),
    ]
}

/// A service asking the relay to disconnect a player, added in version 10.
pub fn disconnection_wire_cases() -> [(Frame<'static>, Vec<u8>); 3] {
    let request = |packet| Frame {
        request_id: RequestId(1),
        packet,
    };
    [
        (
            request(Packet::DisconnectClient(A_PLAYER)),
            vec![0, 4, 12, 1, 32, 42],
        ),
        (request(Packet::ClientDisconnected), vec![0, 3, 12, 1, 33]),
        (
            request(Packet::DisconnectClientRejected(
                DisconnectRejection::ClientNotConnected,
            )),
            vec![0, 4, 12, 1, 34, 1],
        ),
    ]
}

pub fn presence_wire_cases() -> [(PresenceEvent<'static>, Vec<u8>); 3] {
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
        (
            PresenceEvent::Disconnected {
                client_id: A_PLAYER,
                reason: DisconnectReason::DisconnectedByService,
            },
            vec![1, 42, 2],
        ),
    ]
}
