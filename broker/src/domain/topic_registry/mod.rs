pub mod error;

use self::error::TopicLookupError;
use crate::domain::client::ClientId;
use crate::domain::message::Message;
use crate::domain::topic::{Dispatch, Topic, TopicId};
use crate::domain::topic_registry::error::SubscribeError;
use std::collections::HashMap;

pub use self::error::{PublishError, TakeNextMessageError};

/// Owns registered topics and delegates operations on their queues and subscriptions.
#[derive(Default)]
pub struct TopicRegistry {
    topics: HashMap<TopicId, Topic>,
}

impl TopicRegistry {
    pub fn register_topic(&mut self, topic_id: TopicId, max_pending_messages: usize) {
        self.topics
            .entry(topic_id)
            .or_insert_with(|| Topic::new(max_pending_messages));
    }

    pub fn publish(&mut self, message: Message) -> Result<(), PublishError> {
        let Some(topic) = self.topics.get_mut(&message.topic_id) else {
            return Err(PublishError::TopicNotRegistered(message));
        };

        topic.enqueue(message).map_err(PublishError::TopicQueueFull)
    }

    pub fn take_next_message(
        &mut self,
        topic_id: TopicId,
    ) -> Result<Option<Message>, TakeNextMessageError> {
        let topic = self.registered_topic_mut(topic_id)?;
        Ok(topic.dequeue())
    }

    pub fn subscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, SubscribeError> {
        let topic = self.registered_topic_mut(topic_id)?;
        Ok(topic.add_subscriber(client_id))
    }

    pub fn subscriber_ids_for(
        &self,
        topic_id: TopicId,
    ) -> Result<impl Iterator<Item = ClientId> + '_, TopicLookupError> {
        let topic = self
            .topics
            .get(&topic_id)
            .ok_or(TopicLookupError::TopicNotRegistered(topic_id))?;

        Ok(topic.subscriber_ids())
    }

    pub fn take_next_dispatch(
        &mut self,
        topic_id: TopicId,
    ) -> Result<Option<Dispatch>, TopicLookupError> {
        let topic = self.registered_topic_mut(topic_id)?;
        Ok(topic.take_next_dispatch())
    }

    pub fn unsubscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicLookupError> {
        let topic = self.registered_topic_mut(topic_id)?;
        Ok(topic.remove_subscriber(client_id))
    }

    pub fn unsubscribe_from_topics(
        &mut self,
        client_id: ClientId,
        topic_ids: impl IntoIterator<Item = TopicId>,
    ) {
        for topic_id in topic_ids {
            let Some(topic) = self.topics.get_mut(&topic_id) else {
                continue;
            };
            topic.remove_subscriber(client_id);
        }
    }

    fn registered_topic_mut(&mut self, topic_id: TopicId) -> Result<&mut Topic, TopicLookupError> {
        self.topics
            .get_mut(&topic_id)
            .ok_or(TopicLookupError::TopicNotRegistered(topic_id))
    }
}
