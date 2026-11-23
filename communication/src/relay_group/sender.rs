use super::interest::Interest;
use super::join::{Exchange, join_all};
use super::receiver::{Liveness, forward};
use super::{
    GroupRelay, RelayFailure, RelayGroupError, RelayGroupEvent, RelayId, RelayNotConnected,
};
use crate::{
    CloseError, RelayConnection, RelaySender, RequestError, SendPublicationError, TopicId,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// The sending half of a [`RelayGroup`](super::RelayGroup).
///
/// - Creating, removing and subscribing to a topic happens on every
///   connected relay.
/// - A publication goes to the relays the topic concerns: those where this
///   game server subscribed clients to it, through [`Self::relay`]. Each of
///   those relays delivers it to its own subscribers only.
/// - What is aimed at one client goes to that client's relay, also through
///   [`Self::relay`].
///
/// Subscribe to [`TopicId::PRESENCE`] so the group notices the players that
/// leave; otherwise it keeps publishing to a relay after its last subscriber
/// has gone, until that player is unsubscribed.
pub struct RelayGroupSender {
    /// Indexed by [`RelayId`]; `None` once a relay is known to be lost.
    relays: Vec<Option<Member>>,
    events: mpsc::Sender<RelayGroupEvent>,
}

struct Member {
    sender: RelaySender,
    liveness: Liveness,
    interest: Interest,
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

/// Which relays an operation is sent to.
#[derive(Clone, Copy)]
enum Reach {
    EveryRelay,
    RelaysConcernedBy(TopicId),
}

impl Reach {
    fn includes(self, member: &Member) -> bool {
        match self {
            Self::EveryRelay => true,
            Self::RelaysConcernedBy(topic_id) => member.interest.concerns(topic_id),
        }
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
        let interest = Interest::default();
        let forwarding = forward(
            relay,
            receiver,
            self.events.clone(),
            liveness.clone(),
            interest.clone(),
        );
        self.relays.push(Some(Member {
            sender,
            liveness,
            interest,
            forwarding: Forwarding(forwarding),
        }));
        relay
    }

    /// The relays that are still connected.
    pub fn connected_relays(&self) -> Vec<RelayId> {
        self.members().map(|(relay, _)| relay).collect()
    }

    /// The relays a publication to `topic_id` is sent to.
    pub fn relays_concerned_by(&self, topic_id: TopicId) -> Vec<RelayId> {
        self.members()
            .filter(|(_, member)| member.interest.concerns(topic_id))
            .map(|(relay, _)| relay)
            .collect()
    }

    /// One relay, for operations aimed at one of its clients.
    pub fn relay(&mut self, relay: RelayId) -> Result<GroupRelay<'_>, RelayNotConnected> {
        self.members_mut()
            .find_map(|(id, member)| {
                (id == relay).then(|| GroupRelay::new(&mut member.sender, &member.interest))
            })
            .ok_or(RelayNotConnected(relay))
    }

    pub async fn create_topic(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.request(Reach::EveryRelay, |relay| {
            Box::pin(relay.create_topic(topic_id))
        })
        .await
    }

    /// Removes the topic from every relay, and stops publishing to it on
    /// the relays that removed it.
    pub async fn remove_topic(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        let outcome = self
            .request(Reach::EveryRelay, |relay| {
                Box::pin(relay.remove_topic(topic_id))
            })
            .await;
        let kept: Vec<RelayId> = match &outcome {
            Err(RelayGroupError::Failed(failures)) => {
                failures.iter().map(|failure| failure.relay).collect()
            }
            _ => Vec::new(),
        };
        for (relay, member) in self.members() {
            if !kept.contains(&relay) {
                member.interest.topic_removed(topic_id);
            }
        }
        outcome
    }

    /// Subscribes this game server to a topic on every relay.
    pub async fn subscribe(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.request(Reach::EveryRelay, |relay| {
            Box::pin(relay.subscribe(topic_id))
        })
        .await
    }

    pub async fn unsubscribe(
        &mut self,
        topic_id: TopicId,
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.request(Reach::EveryRelay, |relay| {
            Box::pin(relay.unsubscribe(topic_id))
        })
        .await
    }

    /// Reliably publishes to the clients this game server subscribed to
    /// `topic_id`, on the relays where they are. Relays where it subscribed
    /// nobody to the topic are not contacted.
    pub async fn publish<'a>(
        &'a mut self,
        topic_id: TopicId,
        payload: &'a [u8],
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.request(Reach::RelaysConcernedBy(topic_id), |relay| {
            Box::pin(relay.publish(topic_id, payload))
        })
        .await
    }

    /// Reliably publishes on every connected relay, for a topic whose
    /// subscriptions were not made through this group.
    pub async fn publish_to_every_relay<'a>(
        &'a mut self,
        topic_id: TopicId,
        payload: &'a [u8],
    ) -> Result<(), RelayGroupError<RequestError>> {
        self.request(Reach::EveryRelay, |relay| {
            Box::pin(relay.publish(topic_id, payload))
        })
        .await
    }

    /// Sends a best-effort datagram to the clients this game server
    /// subscribed to `topic_id`, on the relays where they are.
    pub async fn publish_unreliable(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), RelayGroupError<SendPublicationError>> {
        self.send_datagram(Reach::RelaysConcernedBy(topic_id), topic_id, payload)
            .await
    }

    /// Sends a best-effort datagram on every connected relay, for a topic
    /// whose subscriptions were not made through this group.
    pub async fn publish_unreliable_to_every_relay(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), RelayGroupError<SendPublicationError>> {
        self.send_datagram(Reach::EveryRelay, topic_id, payload)
            .await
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

    /// Runs one request on every relay within `reach` at the same time.
    async fn request<'a, E: Send + 'a>(
        &'a mut self,
        reach: Reach,
        operation: impl Fn(&'a mut RelaySender) -> Exchange<'a, Result<(), E>>,
    ) -> Result<(), RelayGroupError<E>> {
        self.require_a_connected_relay()?;
        let exchanges: Vec<Exchange<'a, (RelayId, Result<(), E>)>> = self
            .members_mut()
            .filter(|(_, member)| reach.includes(member))
            .map(|(relay, member)| {
                let exchange = operation(&mut member.sender);
                Box::pin(async move { (relay, exchange.await) }) as Exchange<'a, _>
            })
            .collect();
        summarize(join_all(exchanges).await)
    }

    /// Nothing waits for an answer to a datagram, so the relays are simply
    /// served one after the other.
    async fn send_datagram(
        &mut self,
        reach: Reach,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), RelayGroupError<SendPublicationError>> {
        self.require_a_connected_relay()?;
        let mut outcomes = Vec::new();
        for (relay, member) in self.members_mut() {
            if reach.includes(member) {
                let outcome = member.sender.publish_unreliable(topic_id, payload).await;
                outcomes.push((relay, outcome));
            }
        }
        summarize(outcomes)
    }

    fn require_a_connected_relay<E>(&mut self) -> Result<(), RelayGroupError<E>> {
        match self.members_mut().next() {
            Some(_) => Ok(()),
            None => Err(RelayGroupError::NoRelayConnected),
        }
    }

    /// The members that are connected.
    fn members(&self) -> impl Iterator<Item = (RelayId, &Member)> {
        self.relays
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| Some((RelayId(index as u32), slot.as_ref()?)))
            .filter(|(_, member)| member.liveness.is_connected())
    }

    /// The members that are connected, after letting go of the lost ones.
    fn members_mut(&mut self) -> impl Iterator<Item = (RelayId, &mut Member)> {
        self.forget_lost_relays();
        self.relays
            .iter_mut()
            .enumerate()
            .filter_map(|(index, slot)| Some((RelayId(index as u32), slot.as_mut()?)))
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

/// An operation that had no relay to go to succeeded: nobody was concerned.
fn summarize<E>(outcomes: Vec<(RelayId, Result<(), E>)>) -> Result<(), RelayGroupError<E>> {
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
