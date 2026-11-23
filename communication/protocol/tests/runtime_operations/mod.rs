//! Wire format of the operations added in protocol version 9 (sender-stamped
//! deliveries, direct messages, runtime topics, presence events and session
//! refresh) and version 10 (a service disconnecting a player). The expected
//! bytes are written out by hand, independently of the codec under test.

use crate::fixtures::client_protocol::{a_client_protocol, encoded_frame};
use crate::fixtures::server_protocol::a_server_protocol;
use crate::fixtures::*;
use protocol::{
    AuthenticationRequest, ClientId, DecodeError, DirectMessage, DisconnectRejection, Frame,
    FrameCodec, Packet, PresenceEvent, ProtocolError, Reliability, ReplyKind, ReplyOutcome,
    RequestId, ServerProtocol, ServerProtocolError, TopicId, TopicRejection,
};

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
    let [_, (_, mut bytes), _] = presence_wire_cases();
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
fn disconnection_packets_match_independent_wire_bytes_in_both_directions() {
    let cases = disconnection_wire_cases();

    let encoded = cases.each_ref().map(|(frame, _)| encoded_frame(*frame));
    let decoded = cases
        .each_ref()
        .map(|(_, bytes)| FrameCodec::default().decode(bytes).unwrap().unwrap().frame);

    assert_eq!(
        (encoded, decoded),
        (
            cases.each_ref().map(|(_, bytes)| bytes.clone()),
            cases.each_ref().map(|(frame, _)| *frame)
        )
    );
}

#[test]
fn a_disconnection_request_expects_its_own_reply() {
    let protocol = a_client_protocol();
    let reply = |reply: Packet<'_>| {
        let kind = ReplyKind::for_request(Packet::DisconnectClient(A_PLAYER)).unwrap();
        let bytes = encoded_frame(a_frame().with_packet(reply).build());
        protocol.decode_reply(&bytes, a_frame().build().request_id, kind)
    };

    assert_eq!(
        [
            reply(Packet::ClientDisconnected),
            reply(Packet::DisconnectClientRejected(
                DisconnectRejection::Unauthorized
            )),
            reply(Packet::TopicRemoved),
        ],
        [
            Ok(ReplyOutcome::Accepted),
            Ok(ReplyOutcome::DisconnectRejected(
                DisconnectRejection::Unauthorized
            )),
            Err(ProtocolError::UnexpectedPacket),
        ]
    );
}

#[test]
fn a_disconnection_request_travels_on_the_request_stream_and_never_in_a_datagram() {
    let protocol = a_server_protocol().build();
    let request = Packet::DisconnectClient(A_PLAYER);
    let on_the_stream = encoded_frame(a_frame().with_packet(request).build());
    let in_a_datagram = encoded_frame(Frame {
        request_id: RequestId::UNSOLICITED,
        packet: request,
    });

    assert_eq!(
        (
            protocol
                .decode_request(&on_the_stream)
                .map(|decoded| decoded.map(|decoded| decoded.frame.packet)),
            protocol.decode_unreliable_request(&in_a_datagram)
        ),
        (
            Ok(Some(request)),
            Err(ServerProtocolError::UnexpectedPacket)
        )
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
