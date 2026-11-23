use super::{RelayGroupReceiver, RelayGroupSender};
use crate::RelayConnection;
use tokio::sync::mpsc;

/// How many deliveries may wait for the game server before the relays stop
/// being read. A game server that stays behind is then disconnected by the
/// relays, exactly as a single slow connection would be.
const EVENT_BACKLOG: usize = 4096;

/// Several relay connections used as one. See the [module](super) notes.
pub struct RelayGroup;

impl RelayGroup {
    /// Joins service connections into one group. The relays are numbered in
    /// the order given, starting at zero.
    ///
    /// Must be called within a Tokio runtime: each relay is read on a task
    /// of its own.
    pub fn open(
        connections: impl IntoIterator<Item = RelayConnection>,
    ) -> (RelayGroupSender, RelayGroupReceiver) {
        let (events, received) = mpsc::channel(EVENT_BACKLOG);
        let mut sender = RelayGroupSender::new(events);
        for connection in connections {
            sender.attach(connection);
        }
        (sender, RelayGroupReceiver::new(received))
    }
}
