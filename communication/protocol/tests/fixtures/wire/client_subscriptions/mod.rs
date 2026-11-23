mod malformed;

use protocol::{
    ClientId, ClientSubscription, Frame, Packet, RequestId, SubscriptionRejection, TopicId,
};

pub use malformed::*;

fn a_client_subscription() -> ClientSubscription {
    ClientSubscription {
        client_id: ClientId(2),
        topic_id: TopicId(3),
    }
}

pub fn client_subscription_wire_cases() -> [(Frame<'static>, Vec<u8>); 12] {
    let frame = |packet| Frame {
        request_id: RequestId(1),
        packet,
    };
    [
        (
            frame(Packet::SubscribeClient(a_client_subscription())),
            vec![0, 5, 10, 1, 19, 2, 3],
        ),
        (frame(Packet::ClientSubscribed), vec![0, 3, 10, 1, 20]),
        (
            frame(Packet::SubscribeClientRejected(
                SubscriptionRejection::TopicNotRegistered,
            )),
            vec![0, 4, 10, 1, 21, 0],
        ),
        (
            frame(Packet::SubscribeClientRejected(
                SubscriptionRejection::BrokerBusy,
            )),
            vec![0, 4, 10, 1, 21, 1],
        ),
        (
            frame(Packet::SubscribeClientRejected(
                SubscriptionRejection::Unauthorized,
            )),
            vec![0, 4, 10, 1, 21, 2],
        ),
        (
            frame(Packet::SubscribeClientRejected(
                SubscriptionRejection::ClientNotConnected,
            )),
            vec![0, 4, 10, 1, 21, 3],
        ),
        (
            frame(Packet::UnsubscribeClient(a_client_subscription())),
            vec![0, 5, 10, 1, 22, 2, 3],
        ),
        (frame(Packet::ClientUnsubscribed), vec![0, 3, 10, 1, 23]),
        (
            frame(Packet::UnsubscribeClientRejected(
                SubscriptionRejection::TopicNotRegistered,
            )),
            vec![0, 4, 10, 1, 24, 0],
        ),
        (
            frame(Packet::UnsubscribeClientRejected(
                SubscriptionRejection::BrokerBusy,
            )),
            vec![0, 4, 10, 1, 24, 1],
        ),
        (
            frame(Packet::UnsubscribeClientRejected(
                SubscriptionRejection::Unauthorized,
            )),
            vec![0, 4, 10, 1, 24, 2],
        ),
        (
            frame(Packet::UnsubscribeClientRejected(
                SubscriptionRejection::ClientNotConnected,
            )),
            vec![0, 4, 10, 1, 24, 3],
        ),
    ]
}

pub fn maximum_client_subscription_wire_cases() -> [(Frame<'static>, Vec<u8>); 2] {
    let subscription = ClientSubscription {
        client_id: ClientId(u64::MAX),
        topic_id: TopicId(u32::MAX),
    };
    let frame = |packet| Frame {
        request_id: RequestId(u64::MAX),
        packet,
    };
    [
        (
            frame(Packet::SubscribeClient(subscription)),
            vec![
                0, 27, 10, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 19, 255, 255, 255, 255,
                255, 255, 255, 255, 255, 1, 255, 255, 255, 255, 15,
            ],
        ),
        (
            frame(Packet::UnsubscribeClient(subscription)),
            vec![
                0, 27, 10, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 22, 255, 255, 255, 255,
                255, 255, 255, 255, 255, 1, 255, 255, 255, 255, 15,
            ],
        ),
    ]
}
