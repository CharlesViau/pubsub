use super::interest::Interest;
use super::{GroupDelivery, RelayGroupEvent, RelayId};
use crate::RelayReceiver;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// The receiving half of a [`RelayGroup`](super::RelayGroup).
pub struct RelayGroupReceiver {
    events: mpsc::Receiver<RelayGroupEvent>,
}

impl RelayGroupReceiver {
    pub(super) fn new(events: mpsc::Receiver<RelayGroupEvent>) -> Self {
        Self { events }
    }

    /// The next delivery from any relay, or the news that a relay was lost.
    ///
    /// Returns `None` once the sending half has been dropped or closed.
    pub async fn receive(&mut self) -> Option<RelayGroupEvent> {
        self.events.recv().await
    }
}

/// Whether a relay of the group is still connected, as seen by the task
/// that reads from it.
#[derive(Clone, Default)]
pub(super) struct Liveness(Arc<AtomicBool>);

impl Liveness {
    pub(super) fn connected() -> Self {
        Self(Arc::new(AtomicBool::new(true)))
    }

    pub(super) fn is_connected(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn lost(&self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Reads one relay on a task of its own and hands what arrives to the
/// group's receiver, until the relay is lost or nobody listens any more.
///
/// Each relay has its own task so that relays are read in parallel. A
/// delivery crosses from that task to the receiver, which is why its payload
/// is copied out of the connection's read buffer.
pub(super) fn forward(
    relay: RelayId,
    mut receiver: RelayReceiver,
    events: mpsc::Sender<RelayGroupEvent>,
    liveness: Liveness,
    interest: Interest,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let event = match receiver.receive().await {
                Ok(delivery) => {
                    interest.heard(&delivery);
                    RelayGroupEvent::Delivery(GroupDelivery::arriving_from(relay, delivery))
                }
                Err(error) => {
                    liveness.lost();
                    let _ = events
                        .send(RelayGroupEvent::RelayLost { relay, error })
                        .await;
                    return;
                }
            };
            if events.send(event).await.is_err() {
                return;
            }
        }
    })
}
