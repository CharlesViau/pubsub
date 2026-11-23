use protocol::{Packet, PublishRejection};

pub fn unreliable_publication_datagram_bytes() -> Vec<u8> {
    vec![
        0, 15, 10, 0, 0, 196, 230, 136, 137, 1, 1, 5, b'f', b'i', b'r', b's', b't',
    ]
}

pub fn publication_rejections() -> [(Packet<'static>, Vec<u8>); 5] {
    [
        (
            Packet::PublishRejected(PublishRejection::TopicNotRegistered),
            vec![0, 12, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 0],
        ),
        (
            Packet::PublishRejected(PublishRejection::TopicQueueFull),
            vec![0, 12, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 1],
        ),
        (
            Packet::PublishRejected(PublishRejection::BrokerBusy),
            vec![0, 12, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 2],
        ),
        (
            Packet::PublishRejected(PublishRejection::Unauthorized),
            vec![0, 12, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 3],
        ),
        (
            Packet::PublishRejected(PublishRejection::ClientNotConnected),
            vec![0, 12, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 4],
        ),
    ]
}
