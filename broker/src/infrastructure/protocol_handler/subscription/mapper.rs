use crate::application::subscriptions::SubscriptionResult;
use crate::domain::topic_registry::error::TopicLookupError;
use protocol::{Packet, SubscriptionRejection};

pub(super) fn subscribe_response(result: SubscriptionResult) -> Packet<'static> {
    match result {
        Ok(_) => Packet::SubscribeAccepted,
        Err(TopicLookupError::TopicNotRegistered(_)) => {
            Packet::SubscribeRejected(SubscriptionRejection::TopicNotRegistered)
        }
    }
}

pub(super) fn unsubscribe_response(result: SubscriptionResult) -> Packet<'static> {
    match result {
        Ok(_) => Packet::UnsubscribeAccepted,
        Err(TopicLookupError::TopicNotRegistered(_)) => {
            Packet::UnsubscribeRejected(SubscriptionRejection::TopicNotRegistered)
        }
    }
}
