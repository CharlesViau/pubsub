pub fn subscribe_bytes() -> Vec<u8> {
    vec![
        0, 16, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 3, 196, 230, 136, 137, 1,
    ]
}

pub fn subscribe_accepted_bytes() -> Vec<u8> {
    vec![0, 11, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 4]
}

pub fn subscribe_rejected_bytes() -> Vec<u8> {
    vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 5, 0]
}

pub fn subscribe_broker_busy_bytes() -> Vec<u8> {
    vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 5, 1]
}

pub fn unsubscribe_bytes() -> Vec<u8> {
    vec![
        0, 16, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 6, 196, 230, 136, 137, 1,
    ]
}

pub fn unsubscribe_accepted_bytes() -> Vec<u8> {
    vec![0, 11, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 7]
}

pub fn unsubscribe_rejected_bytes() -> Vec<u8> {
    vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 8, 0]
}

pub fn subscription_permission_rejections() -> [(protocol::Packet<'static>, Vec<u8>); 4] {
    use protocol::{Packet, SubscriptionRejection};

    [
        (
            Packet::SubscribeRejected(SubscriptionRejection::Unauthorized),
            vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 5, 2],
        ),
        (
            Packet::UnsubscribeRejected(SubscriptionRejection::Unauthorized),
            vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 8, 2],
        ),
        (
            Packet::SubscribeRejected(SubscriptionRejection::ClientNotConnected),
            vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 5, 3],
        ),
        (
            Packet::UnsubscribeRejected(SubscriptionRejection::ClientNotConnected),
            vec![0, 12, 11, 136, 142, 152, 168, 192, 224, 128, 129, 1, 8, 3],
        ),
    ]
}
use super::encoded_frame::EncodedFrameBuilder;

pub fn an_encoded_subscription() -> EncodedFrameBuilder {
    EncodedFrameBuilder::from_bytes(subscribe_bytes())
}

pub fn an_encoded_unsubscription() -> EncodedFrameBuilder {
    EncodedFrameBuilder::from_bytes(unsubscribe_bytes())
}

pub fn an_encoded_subscription_rejection() -> EncodedFrameBuilder {
    EncodedFrameBuilder::from_bytes(subscribe_rejected_bytes())
}

pub fn an_encoded_unsubscription_rejection() -> EncodedFrameBuilder {
    EncodedFrameBuilder::from_bytes(unsubscribe_rejected_bytes())
}

pub fn subscription_frame_bytes() -> [Vec<u8>; 6] {
    [
        subscribe_bytes(),
        subscribe_accepted_bytes(),
        subscribe_rejected_bytes(),
        unsubscribe_bytes(),
        unsubscribe_accepted_bytes(),
        unsubscribe_rejected_bytes(),
    ]
}

pub fn encoded_subscription_frames() -> [EncodedFrameBuilder; 6] {
    subscription_frame_bytes().map(EncodedFrameBuilder::from_bytes)
}
