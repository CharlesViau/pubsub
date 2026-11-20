pub mod error;

use self::error::TopicLookupError;
use crate::domain::broker::error::SubscribeError;
use crate::domain::client::ClientId;
use crate::domain::message::Message;
use crate::domain::topic::{Dispatch, Topic, TopicId};
use std::collections::HashMap;

pub use self::error::{PublishError, TakeNextMessageError};

#[derive(Default)]
pub struct Broker {
    topics: HashMap<TopicId, Topic>,
}

impl Broker {
    pub fn register_topic(&mut self, topic_id: TopicId) {
        self.topics.entry(topic_id).or_default();
    }

    pub fn publish(&mut self, message: Message) -> Result<(), PublishError> {
        let Some(topic) = self.topics.get_mut(&message.topic_id) else {
            return Err(PublishError::TopicNotRegistered(message));
        };

        topic.enqueue(message);
        Ok(())
    }

    pub fn take_next_message(
        &mut self,
        topic_id: TopicId,
    ) -> Result<Option<Message>, TakeNextMessageError> {
        let topic = self
            .topics
            .get_mut(&topic_id)
            .ok_or(TakeNextMessageError::TopicNotRegistered(topic_id))?;

        Ok(topic.dequeue())
    }

    pub fn subscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, SubscribeError> {
        let topic = self
            .topics
            .get_mut(&topic_id)
            .ok_or(SubscribeError::TopicNotRegistered(topic_id))?;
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
        let topic = self
            .topics
            .get_mut(&topic_id)
            .ok_or(TopicLookupError::TopicNotRegistered(topic_id))?;

        Ok(topic.take_next_dispatch())
    }
    pub fn unsubscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicLookupError> {
        let topic = self
            .topics
            .get_mut(&topic_id)
            .ok_or(TopicLookupError::TopicNotRegistered(topic_id))?;

        Ok(topic.remove_subscriber(client_id))
    }

    pub fn unsubscribe_from_all_topics(&mut self, client_id: ClientId) {
        for topic in self.topics.values_mut() {
            topic.remove_subscriber(client_id);
        }
    }
}
