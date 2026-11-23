use super::join::{Exchange, join_all};
use super::receiver::{Liveness, forward};
use super::{RelayFailure, RelayGroupError, RelayGroupEvent, RelayId, RelayNotConnected};
use crate::{
    CloseError, RelayConnection, RelaySender, RequestError, SendPublicationError, TopicId,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// The sending half of a [`RelayGroup`](super::RelayGroup).
///
/// Operations that concern a topic go to every connected relay. Operations
/// that concern one client go to that client's relay, reached with
/// [`Self::relay`].
pub struct RelayGroupSender {
    /// Indexed by [`RelayId`]; `None` once a relay is known to be lost.
    relays: Vec<Option<Member>>,
    events: mpsc::Sender<RelayGroupEvent>,
}

struct Member {
    sender: RelaySender,
    liveness: Liveness,
    forwarding: Forwarding,
}

/// The task that reads a relay. It stops when its member is forgotten, so
/// a relay is never read on behalf of a group that no longer uses it.
struct Forwarding(JoinHandle<()>);

impl Drop for Forwarding {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl RelayGroupSender {
    pub(super) fn new(events: mpsc::Sender<RelayGroupEvent>) -> Self {
        Self {
            relays: Vec::new(),
            events,
        }
    }

    /// Adds a relay to the group and returns the number it is known by.
    ///
    /// Use it to grow the group, and to come back to a relay that was lost:
    /// the new connection is a new member, on which topics, subscriptions
    /// and publication grants must be set up again.
    pub fn attach(&mut self, connection: RelayConnection) -> RelayId {
        let relay =
            RelayId(u32::try_from(self.relays.len()).expect("a group has fewer than 2^32 relays"));
        let (sender, receiver) = connection.split();
        let liveness = Liveness::connected();
        let forwarding = forward(relay, receiver, self.events.clone(), liveness.clone());
        self.relays.push(Some(Member {
            sender,
            liveness,
            forwarding: Forwarding(forwarding),
        }));
        relay
    }

    /// The relays that are still connected.
    pub fn connected_relays(&self) -> Vec<RelayId> {
        self.relays
            .iter()
            .enumerate()
            .filter(|(_, slot)| {
                slot.as_ref()
                    .is_some_and(|member| member.liveness.is_connected())
            })
            .map(|(index, _)| RelayId(index as u32))
            .collect()
    }

    /// The connection to one relay, for operations aimed at one of its
    /// clients: direct messages, subscriptions, publication grants,
    /// disconnection.
    pub fn relay(&mut self, relay: RelayId) -> Result<&mut RelaySender, RelayNotConnected> {
        self.connected()
            .find_map(|(id, sender)| (id == relay).then_some(sender))
            .ok_or(RelayNotConnected(relay))
    }

    pub async fn create_topic(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.on_every_relay(|relay| Box::pin(relay.create_topic(topic_id)))
            .await
    }

    pub async fn remove_topic(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.on_every_relay(|relay| Box::pin(relay.remove_topic(topic_id)))
            .await
    }

    pub async fn subscribe(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.on_every_relay(|relay| Box::pin(relay.subscribe(topic_id)))
            .await
    }

    pub async fn unsubscribe(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.on_every_relay(|relay| Box::pin(relay.unsubscribe(topic_id)))
            .await
    }

    /// Reliably publishes to the subscribers of `topic_id` on every relay.
    pub async fn publish<'a>(
        &'a mut self,
        topic_id: TopicId,
        payload: &'a [u8],
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.on_every_relay(|relay| Box::pin(relay.publish(topic_id, payload)))
            .await
    }

    /// Sends a best-effort datagram to the subscribers of `topic_id` on
    /// every relay. Nothing waits for an answer, so the relays are simply
    /// served one after the other.
    pub async fn publish_unreliable(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), RelayGroupError<SendPublicationError>> {
        let mut outcomes = Vec::new();
        for (relay, sender) in self.connected() {
            outcomes.push((relay, sender.publish_unreliable(topic_id, payload).await));
        }
        summarize(outcomes)
    }

    /// Closes every connection. The receiving half then reports the end of
    /// the group.
    pub async fn close(mut self) -> Result<(), CloseError> {
        let mut outcome = Ok(());
        for member in self.relays.drain(..).flatten() {
            let Member {
                sender, forwarding, ..
            } = member;
            // Reading stops first, so that closing on purpose is not
            // reported as a lost relay.
            drop(forwarding);
            outcome = outcome.and(sender.close().await);
        }
        outcome
    }

    /// Runs one request on every connected relay at the same time.
    async fn on_every_relay<'a, E: Send + 'a>(
        &'a mut self,
        operation: impl Fn(&'a mut RelaySender) -> Exchange<'a, Result<(), E>>,
    ) -> Result<(), RelayGroupError<E>> {
        let exchanges: Vec<Exchange<'a, (RelayId, Result<(), E>)>> = self
            .connected()
            .map(|(relay, sender)| {
                let exchange = operation(sender);
                Box::pin(async move { (relay, exchange.await) }) as Exchange<'a, _>
            })
            .collect();
        summarize(join_all(exchanges).await)
    }

    /// The members that are connected.
    fn connected(&mut self) -> impl Iterator<Item = (RelayId, &mut RelaySender)> {
        self.forget_lost_relays();
        self.relays
            .iter_mut()
            .enumerate()
            .filter_map(|(index, slot)| Some((RelayId(index as u32), &mut slot.as_mut()?.sender)))
    }

    /// Lets go of the relays that the reading side has seen fail. Their
    /// numbers stay taken.
    fn forget_lost_relays(&mut self) {
        for slot in &mut self.relays {
            if slot
                .as_ref()
                .is_some_and(|member| !member.liveness.is_connected())
            {
                *slot = None;
            }
        }
    }
}

fn summarize<E>(outcomes: Vec<(RelayId, Result<(), E>)>) -> Result<(), RelayGroupError<E>> {
    if outcomes.is_empty() {
        return Err(RelayGroupError::NoRelayConnected);
    }
    let failures: Vec<RelayFailure<E>> = outcomes
        .into_iter()
        .filter_map(|(relay, outcome)| {
            Some(RelayFailure {
                relay,
                error: outcome.err()?,
            })
        })
        .collect();
    if failures.is_empty() {
        Ok(())
    } else {
        Err(RelayGroupError::Failed(failures))
    }
}
