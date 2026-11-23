use super::interest::Interest;
use crate::{ClientId, RelaySender, RequestError, SubscriptionRejection, TopicId};
use std::ops::{Deref, DerefMut};

/// One relay of a group, borrowed for operations aimed at one of its
/// clients: direct messages, subscriptions, publication grants,
/// disconnection.
///
/// It is the relay's ordinary [`RelaySender`], with one difference: the
/// group remembers the clients subscribed and unsubscribed through it, and
/// so knows which relays a topic concerns.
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
}

impl Deref for GroupRelay<'_> {
    type Target = RelaySender;

    fn deref(&self) -> &RelaySender {
        self.sender
    }
}

impl DerefMut for GroupRelay<'_> {
    fn deref_mut(&mut self) -> &mut RelaySender {
        self.sender
    }
}
