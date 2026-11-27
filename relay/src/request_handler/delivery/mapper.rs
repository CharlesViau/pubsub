use crate::reliability::delivery_reliability;
use broker::Message;
use communication::{ClientId, Delivery, TopicId};

pub(super) fn delivery(message: &Message) -> Delivery<'_> {
    Delivery {
        topic_id: TopicId(message.topic_id().0),
        sender: message
            .sender()
            .map_or(ClientId::RELAY, |sender| ClientId(sender.0)),
        reliability: delivery_reliability(message.reliability()),
        payload: message.payload(),
    }
}
