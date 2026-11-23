use protocol::{
    ClientId, Frame, Packet, PublicationPermission, PublicationPermissionRejection, RequestId,
    TopicId,
};

pub fn a_publication_permission() -> PublicationPermission {
    PublicationPermission {
        client_id: ClientId(2),
        topic_id: TopicId(3),
    }
}

pub fn publication_permission_wire_cases() -> [(Frame<'static>, Vec<u8>); 12] {
    let frame = |packet| Frame {
        request_id: RequestId(1),
        packet,
    };
    [
        (
            frame(Packet::GrantPublication(a_publication_permission())),
            vec![0, 5, 10, 1, 13, 2, 3],
        ),
        (frame(Packet::PublicationGranted), vec![0, 3, 10, 1, 14]),
        (
            frame(Packet::GrantPublicationRejected(
                PublicationPermissionRejection::TopicNotRegistered,
            )),
            vec![0, 4, 10, 1, 15, 0],
        ),
        (
            frame(Packet::GrantPublicationRejected(
                PublicationPermissionRejection::Unauthorized,
            )),
            vec![0, 4, 10, 1, 15, 1],
        ),
        (
            frame(Packet::GrantPublicationRejected(
                PublicationPermissionRejection::ClientNotConnected,
            )),
            vec![0, 4, 10, 1, 15, 2],
        ),
        (
            frame(Packet::GrantPublicationRejected(
                PublicationPermissionRejection::BrokerBusy,
            )),
            vec![0, 4, 10, 1, 15, 3],
        ),
        (
            frame(Packet::RevokePublication(a_publication_permission())),
            vec![0, 5, 10, 1, 16, 2, 3],
        ),
        (frame(Packet::PublicationRevoked), vec![0, 3, 10, 1, 17]),
        (
            frame(Packet::RevokePublicationRejected(
                PublicationPermissionRejection::TopicNotRegistered,
            )),
            vec![0, 4, 10, 1, 18, 0],
        ),
        (
            frame(Packet::RevokePublicationRejected(
                PublicationPermissionRejection::Unauthorized,
            )),
            vec![0, 4, 10, 1, 18, 1],
        ),
        (
            frame(Packet::RevokePublicationRejected(
                PublicationPermissionRejection::ClientNotConnected,
            )),
            vec![0, 4, 10, 1, 18, 2],
        ),
        (
            frame(Packet::RevokePublicationRejected(
                PublicationPermissionRejection::BrokerBusy,
            )),
            vec![0, 4, 10, 1, 18, 3],
        ),
    ]
}

pub fn publication_permission_frames_with_unknown_rejections() -> [Vec<u8>; 2] {
    [vec![0, 4, 10, 1, 15, 4], vec![0, 4, 10, 1, 18, 4]]
}
