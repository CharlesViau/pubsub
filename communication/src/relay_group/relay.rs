use super::interest::Interest;
use crate::{
    ClientId, RelaySender, RequestError, SendPublicationError, SubscriptionRejection, TopicId,
};

/// One relay of a group, borrowed for operations aimed at one of its
/// clients: direct messages, subscriptions, publication grants,
/// disconnection.
///
/// The group remembers the clients subscribed and unsubscribed through it,
/// and so knows which relays a topic concerns.
pub struct GroupRelay<'a> {
    sender: &'a mut RelaySender,
    interest: &'a Interest,
}

impl<'a> GroupRelay<'a> {
    pub(super) fn new(sender: &'a mut RelaySender, interest: &'a Interest) -> Self {
        Self { sender, interest }
    }

    /// Subscribes a client of this relay to a topic. From then on the
    /// group's publications to that topic are sent to this relay.
    pub async fn subscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        // Recorded before the relay answers: if the answer is lost the
        // subscription may exist, and publishing to a relay that turns out
        // to have nobody costs little, while skipping one that has a
        // subscriber loses messages.
        let newly_recorded = self.interest.subscribed(client_id, topic_id);
        let outcome = self.sender.subscribe_client(client_id, topic_id).await;
        if newly_recorded && matches!(outcome, Err(RequestError::SubscriptionRejected(_))) {
            self.interest.unsubscribed(client_id, topic_id);
        }
        outcome
    }

    /// Unsubscribes a client of this relay from a topic.
    pub async fn unsubscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        let outcome = self.sender.unsubscribe_client(client_id, topic_id).await;
        let gone = matches!(
            outcome,
            Ok(())
                | Err(RequestError::SubscriptionRejected(
                    SubscriptionRejection::ClientNotConnected
                ))
        );
        if gone {
            self.interest.unsubscribed(client_id, topic_id);
        }
        outcome
    }

    pub async fn create_topic(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.sender.create_topic(topic_id).await
    }

    pub async fn remove_topic(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.sender.remove_topic(topic_id).await?;
        self.interest.topic_removed(topic_id);
        Ok(())
    }

    pub async fn grant_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.sender.grant_publication(client_id, topic_id).await
    }

    pub async fn revoke_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.sender.revoke_publication(client_id, topic_id).await
    }

    pub async fn send_to_client(
        &mut self,
        client_id: ClientId,
        payload: &[u8],
    ) -> Result<(), RequestError> {
        self.sender.send_to_client(client_id, payload).await
    }

    pub async fn send_to_client_unreliable(
        &mut self,
        client_id: ClientId,
        payload: &[u8],
    ) -> Result<(), SendPublicationError> {
        self.sender
            .send_to_client_unreliable(client_id, payload)
            .await
    }

    pub async fn disconnect_client(&mut self, client_id: ClientId) -> Result<(), RequestError> {
        self.sender.disconnect_client(client_id).await
    }
}
