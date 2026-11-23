use crate::fixtures::*;
use protocol::{ClientId, DecodeError, FrameCodec, Packet, PublicationPermission, TopicId};

#[test]
fn publication_permission_packets_match_independent_wire_bytes() {
    let cases = publication_permission_wire_cases();
    let encoded = cases.each_ref().map(|(frame, _)| {
        let mut bytes = Vec::new();
        FrameCodec::default()
            .encode_into(*frame, &mut bytes)
            .unwrap();
        bytes
    });

    assert_eq!(encoded, cases.map(|(_, bytes)| bytes));
}

#[test]
fn publication_permission_packets_decode_from_independent_wire_bytes() {
    let cases = publication_permission_wire_cases();

    let decoded = cases
        .each_ref()
        .map(|(_, bytes)| FrameCodec::default().decode(bytes).unwrap().unwrap().frame);

    assert_eq!(decoded, cases.each_ref().map(|(frame, _)| *frame));
}

#[test]
fn publication_permission_identifiers_preserve_their_maximum_values() {
    let frame = a_frame()
        .with_packet(Packet::GrantPublication(PublicationPermission {
            client_id: ClientId(u64::MAX),
            topic_id: TopicId(u32::MAX),
        }))
        .build();
    let mut bytes = Vec::new();

    FrameCodec::default()
        .encode_into(frame, &mut bytes)
        .unwrap();
    let decoded = FrameCodec::default().decode(&bytes).unwrap().unwrap();

    assert_eq!(decoded.frame, frame);
}

#[test]
fn publication_permission_rejections_reject_unknown_reason_codes() {
    let cases = publication_permission_frames_with_unknown_rejections();

    let decoded = cases
        .each_ref()
        .map(|bytes| FrameCodec::default().decode(bytes));

    assert!(decoded.iter().all(|result| matches!(
        result,
        Err(DecodeError::InvalidMessage(postcard::Error::SerdeDeCustom))
    )));
}
