use crate::{ClientId, Delivery, PresenceEvent, TopicId};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The clients of one relay that this game server subscribed, topic by
/// topic. A topic that has nobody here is not published to this relay.
///
/// Shared by the sending half, which records subscriptions, and the task
/// that reads the relay, which sees players leave.
#[derive(Clone, Default)]
pub(super) struct Interest(Arc<Mutex<Subscribers>>);

/// Never holds a topic without clients.
type Subscribers = HashMap<TopicId, HashSet<ClientId>>;

impl Interest {
    /// Records a subscription and says whether it was not known before.
    pub(super) fn subscribed(&self, client: ClientId, topic: TopicId) -> bool {
        self.subscribers().entry(topic).or_default().insert(client)
    }

    pub(super) fn unsubscribed(&self, client: ClientId, topic: TopicId) {
        let mut subscribers = self.subscribers();
        if let Some(clients) = subscribers.get_mut(&topic) {
            clients.remove(&client);
            if clients.is_empty() {
                subscribers.remove(&topic);
            }
        }
    }

    pub(super) fn topic_removed(&self, topic: TopicId) {
        self.subscribers().remove(&topic);
    }

    /// Forgets a client the relay reports as gone: the relay dropped its
    /// subscriptions with it.
    pub(super) fn heard(&self, delivery: &Delivery<'_>) {
        if let Some(client) = departed_client(delivery) {
            self.subscribers().retain(|_, clients| {
                clients.remove(&client);
                !clients.is_empty()
            });
        }
    }

    /// Whether a publication to `topic` has anyone to reach on this relay.
    pub(super) fn concerns(&self, topic: TopicId) -> bool {
        self.subscribers().contains_key(&topic)
    }

    fn subscribers(&self) -> MutexGuard<'_, Subscribers> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The client a presence event from the relay reports as disconnected.
fn departed_client(delivery: &Delivery<'_>) -> Option<ClientId> {
    if delivery.topic_id != TopicId::PRESENCE || delivery.sender != ClientId::RELAY {
        return None;
    }
    match PresenceEvent::decode(delivery.payload) {
        Ok(PresenceEvent::Disconnected { client_id, .. }) => Some(client_id),
        _ => None,
    }
}
