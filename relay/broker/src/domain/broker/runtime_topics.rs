//! Topics that services create and remove while the broker runs.

use super::*;

impl Broker {
    /// Registers a topic at runtime. Returns whether the topic was new.
    pub fn request_create_topic(
        &mut self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicManagementError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        if self.is_reserved(topic_id) {
            return Err(TopicManagementError::Reserved(topic_id));
        }
        if self.topics.ensure_registered(topic_id).is_ok() {
            return Ok(false);
        }
        if self.topics.len() >= self.settings.max_topics {
            return Err(TopicManagementError::TopicLimitReached);
        }
        self.topics
            .register_topic(topic_id, self.settings.dynamic_topic_capacity);
        Ok(true)
    }

    /// Removes a topic together with its subscriptions and publication grants.
    pub fn request_remove_topic(
        &mut self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), TopicManagementError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        if self.is_reserved(topic_id) {
            return Err(TopicManagementError::Reserved(topic_id));
        }
        let subscriber_ids = self
            .topics
            .remove_topic(topic_id)
            .ok_or(TopicManagementError::TopicNotRegistered(topic_id))?;
        for client_id in subscriber_ids {
            self.clients.remove_subscription(client_id, topic_id);
        }
        self.clients.revoke_publication_for_all(topic_id);
        Ok(())
    }
}
