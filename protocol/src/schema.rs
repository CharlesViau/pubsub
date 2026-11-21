use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RequestId(pub u64);

impl RequestId {
    pub const UNSOLICITED: Self = Self(0);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TopicId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publish<'a> {
    pub topic_id: TopicId,
    pub reliability: Reliability,
    #[serde(borrow, with = "serde_bytes")]
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery<'a> {
    pub topic_id: TopicId,
    pub reliability: Reliability,
    #[serde(borrow, with = "serde_bytes")]
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublishRejection {
    TopicNotRegistered,
    TopicQueueFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubscriptionRejection {
    TopicNotRegistered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Packet<'a> {
    Publish(#[serde(borrow)] Publish<'a>),
    PublishAccepted,
    PublishRejected(PublishRejection),
    Subscribe(TopicId),
    SubscribeAccepted,
    SubscribeRejected(SubscriptionRejection),
    Unsubscribe(TopicId),
    UnsubscribeAccepted,
    UnsubscribeRejected(SubscriptionRejection),
    Delivery(#[serde(borrow)] Delivery<'a>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frame<'a> {
    pub request_id: RequestId,
    #[serde(borrow)]
    pub packet: Packet<'a>,
}

impl<'a> Frame<'a> {
    pub fn delivery(delivery: Delivery<'a>) -> Self {
        Self {
            request_id: RequestId::UNSOLICITED,
            packet: Packet::Delivery(delivery),
        }
    }
}
