use crate::domain::message::{Message, Reliability as MessageReliability};
use protocol::{Delivery, Frame, Reliability, TopicId};

pub(super) fn delivery_frame(message: &Message) -> Frame<'_> {
    Frame::delivery(Delivery {
        topic_id: TopicId(message.topic_id.0),
        reliability: reliability(message.reliability),
        payload: &message.payload,
    })
}

fn reliability(value: MessageReliability) -> Reliability {
    match value {
        MessageReliability::Reliable => Reliability::Reliable,
        MessageReliability::Unreliable => Reliability::Unreliable,
    }
}
