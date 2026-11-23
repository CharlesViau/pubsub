use crate::fixtures::client_protocol::*;
use crate::fixtures::*;
use protocol::{AuthenticationRejection, Packet, ProtocolError, ReplyKind, ReplyOutcome};

#[test]
fn each_request_selects_its_reply_kind() {
    for (packet, expected) in requests_with_reply_kinds() {
        let kind = ReplyKind::for_request(packet);

        assert_eq!(kind, Ok(expected), "request {packet:?}");
    }
}

#[test]
fn responses_and_deliveries_cannot_select_a_request_reply_kind() {
    let packets = accepted_replies()
        .into_iter()
        .chain(rejected_replies())
        .map(|(_, packet, _)| packet)
        .chain([Packet::Delivery(a_delivery().build())]);

    for packet in packets {
        let kind = ReplyKind::for_request(packet);

        assert_eq!(
            kind,
            Err(ProtocolError::UnexpectedPacket),
            "packet {packet:?}"
        );
    }
}

#[test]
fn accepted_and_rejected_replies_preserve_the_outcome_of_each_operation() {
    let protocol = a_client_protocol();

    for (kind, packet, expected) in accepted_replies().into_iter().chain(rejected_replies()) {
        let bytes = encoded_frame(a_frame().with_packet(packet).build());

        let outcome = protocol.decode_reply(&bytes, a_request_id(), kind);

        assert_eq!(outcome, Ok(expected), "reply kind {kind:?}");
    }
}

#[test]
fn replies_for_another_operation_are_rejected_even_when_the_identifier_matches() {
    let protocol = a_client_protocol();

    for (kind, packet, _) in accepted_replies().into_iter().chain(rejected_replies()) {
        let bytes = encoded_frame(a_frame().with_packet(packet).build());
        for (other_kind, _, _) in accepted_replies()
            .into_iter()
            .filter(|(other, _, _)| *other != kind)
        {
            let outcome = protocol.decode_reply(&bytes, a_request_id(), other_kind);

            assert_eq!(
                outcome,
                Err(ProtocolError::UnexpectedPacket),
                "{kind:?} reply to {other_kind:?}"
            );
        }
    }
}

#[test]
fn authentication_required_is_a_valid_reply_to_every_operation() {
    let protocol = a_client_protocol();
    let reason = AuthenticationRejection::Required;
    let bytes = encoded_frame(
        a_frame()
            .with_packet(Packet::AuthenticationRejected(reason))
            .build(),
    );

    for (kind, _, _) in accepted_replies() {
        let outcome = protocol.decode_reply(&bytes, a_request_id(), kind);

        assert_eq!(
            outcome,
            Ok(ReplyOutcome::AuthenticationRejected(reason)),
            "reply kind {kind:?}"
        );
    }
}

#[test]
fn other_authentication_rejections_are_valid_only_during_authentication() {
    let protocol = a_client_protocol();

    for reason in [
        AuthenticationRejection::InvalidCredentials,
        AuthenticationRejection::Unavailable,
    ] {
        let bytes = encoded_frame(
            a_frame()
                .with_packet(Packet::AuthenticationRejected(reason))
                .build(),
        );
        for (kind, _, _) in accepted_replies() {
            let expected = if kind == ReplyKind::Authentication {
                Ok(ReplyOutcome::AuthenticationRejected(reason))
            } else {
                Err(ProtocolError::UnexpectedPacket)
            };

            let outcome = protocol.decode_reply(&bytes, a_request_id(), kind);

            assert_eq!(outcome, expected, "{reason:?} reply to {kind:?}");
        }
    }
}

#[test]
fn an_unexpected_identifier_takes_precedence_over_reply_packet_validation() {
    let protocol = a_client_protocol();
    let frame = a_frame().with_packet(Packet::UnsubscribeAccepted).build();
    let bytes = encoded_frame(frame);

    let outcome = protocol.decode_reply(&bytes, another_request_id(), ReplyKind::Publication);

    assert_eq!(
        outcome,
        Err(ProtocolError::UnexpectedRequestId {
            expected: another_request_id(),
            received: frame.request_id,
        })
    );
}

#[test]
fn authentication_required_still_has_to_match_the_request_identifier() {
    let protocol = a_client_protocol();
    let bytes = encoded_frame(
        a_frame()
            .with_packet(Packet::AuthenticationRejected(
                AuthenticationRejection::Required,
            ))
            .build(),
    );

    let outcome = protocol.decode_reply(&bytes, another_request_id(), ReplyKind::Publication);

    assert_eq!(
        outcome,
        Err(ProtocolError::UnexpectedRequestId {
            expected: another_request_id(),
            received: a_request_id(),
        })
    );
}
