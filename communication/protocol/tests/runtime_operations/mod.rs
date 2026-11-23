//! Wire format of the operations added in protocol version 9: sender-stamped
//! deliveries, direct messages, runtime topics, presence events and session
//! refresh. The expected bytes are written out by hand, independently of the
//! codec under test.

use crate::fixtures::client_protocol::{a_client_protocol, encoded_frame};
use crate::fixtures::server_protocol::a_server_protocol;
use crate::fixtures::*;
use protocol::{
    AuthenticationRequest, ClientId, ConnectedClient, DecodeError, Delivery, DirectMessage,
    DisconnectReason, Frame, FrameCodec, Packet, PresenceEvent, ProtocolError, PublishRejection,
    Reliability, ReplyKind, ReplyOutcome, RequestId, ServerProtocol, ServerProtocolError, TopicId,
    TopicRejection,
};

const A_DIRECT_PAYLOAD: &[u8] = b"hi";

fn runtime_operation_wire_cases() -> [(Frame<'static>, Vec<u8>); 9] {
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
            Frame::delivery(Delivery {
                topic_id: TopicId(1),
                sender: ClientId(300),
                reliability: Reliability::Reliable,
                payload: A_DIRECT_PAYLOAD,
            }),
            vec![0, 10, 9, 0, 9, 1, 172, 2, 0, 2, b'h', b'i'],
        ),
    ]
}

fn presence_wire_cases() -> [(PresenceEvent<'static>, Vec<u8>); 2] {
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

#[test]
fn runtime_operation_packets_match_independent_wire_bytes() {
    let cases = runtime_operation_wire_cases();

    let encoded = cases.each_ref().map(|(frame, _)| encoded_frame(*frame));

    assert_eq!(encoded, cases.map(|(_, bytes)| bytes));
}

#[test]
fn runtime_operation_packets_decode_from_independent_wire_bytes() {
    let cases = runtime_operation_wire_cases();

    let decoded = cases
        .each_ref()
        .map(|(_, bytes)| FrameCodec::default().decode(bytes).unwrap().unwrap().frame);

    assert_eq!(decoded, cases.each_ref().map(|(frame, _)| *frame));
}

#[test]
fn presence_events_match_independent_wire_bytes_in_both_directions() {
    let cases = presence_wire_cases();

    let encoded = cases.each_ref().map(|(event, _)| event.encode().unwrap());
    let decoded = cases
        .each_ref()
        .map(|(_, bytes)| PresenceEvent::decode(bytes).unwrap());

    assert_eq!(
        (encoded, decoded),
        (
            cases.each_ref().map(|(_, bytes)| bytes.clone()),
            cases.each_ref().map(|(event, _)| *event)
        )
    );
}

#[test]
fn a_presence_event_followed_by_extra_bytes_is_rejected() {
    let [_, (_, mut bytes)] = presence_wire_cases();
    bytes.push(0);

    assert_eq!(
        PresenceEvent::decode(&bytes),
        Err(DecodeError::InvalidLength)
    );
}

#[test]
fn identifiers_from_the_reserved_boundary_upward_belong_to_the_relay() {
    let last_client_topic = TopicId(TopicId::FIRST_RESERVED.0 - 1);

    assert_eq!(
        [
            last_client_topic,
            TopicId::FIRST_RESERVED,
            TopicId::DIRECT,
            TopicId::PRESENCE
        ]
        .map(TopicId::is_reserved),
        [false, true, true, true]
    );
}

#[test]
fn topic_operations_and_direct_messages_expect_their_own_replies() {
    let protocol = a_client_protocol();
    let reply = |request: Packet<'_>, reply: Packet<'_>| {
        let kind = ReplyKind::for_request(request).unwrap();
        let bytes = encoded_frame(a_frame().with_packet(reply).build());
        protocol.decode_reply(&bytes, a_frame().build().request_id, kind)
    };
    let a_direct_message = Packet::SendToClient(DirectMessage {
        client_id: ClientId(42),
        reliability: Reliability::Reliable,
        payload: A_DIRECT_PAYLOAD,
    });

    assert_eq!(
        [
            reply(Packet::CreateTopic(TopicId(1)), Packet::TopicCreated),
            reply(
                Packet::RemoveTopic(TopicId(1)),
                Packet::RemoveTopicRejected(TopicRejection::Unauthorized)
            ),
            reply(a_direct_message, Packet::PublishAccepted),
            reply(Packet::CreateTopic(TopicId(1)), Packet::TopicRemoved),
        ],
        [
            Ok(ReplyOutcome::Accepted),
            Ok(ReplyOutcome::TopicRejected(TopicRejection::Unauthorized)),
            Ok(ReplyOutcome::Accepted),
            Err(ProtocolError::UnexpectedPacket),
        ]
    );
}

#[test]
fn an_established_session_may_send_authentication_again_to_refresh_itself() {
    let protocol = a_server_protocol().build();
    let refresh = Packet::Authenticate(AuthenticationRequest::new("a renewed token"));
    let bytes = encoded_frame(a_frame().with_packet(refresh).build());

    let decoded = protocol.decode_request(&bytes).unwrap().unwrap();

    assert_eq!(decoded.frame.packet, refresh);
}

#[test]
fn a_datagram_may_carry_an_unreliable_direct_message_but_not_a_reliable_one() {
    let protocol = a_server_protocol().build();
    let datagram = |reliability| {
        encoded_frame(Frame {
            request_id: RequestId::UNSOLICITED,
            packet: Packet::SendToClient(DirectMessage {
                client_id: ClientId(42),
                reliability,
                payload: A_DIRECT_PAYLOAD,
            }),
        })
    };
    let (unreliable, reliable) = (
        datagram(Reliability::Unreliable),
        datagram(Reliability::Reliable),
    );

    assert!(matches!(
        (
            protocol.decode_unreliable_request(&unreliable),
            protocol.decode_unreliable_request(&reliable)
        ),
        (
            Ok(Packet::SendToClient(DirectMessage {
                client_id: ClientId(42),
                ..
            })),
            Err(ServerProtocolError::UnexpectedReliability)
        )
    ));
}
