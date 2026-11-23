//! One game server using several relays as if they were one.
//!
//! Every player is connected to exactly one relay, and a game server is
//! connected to all of them. Relays do not talk to each other: what a game
//! server publishes to a topic goes to the relays where it subscribed
//! players to that topic, each of those relays delivers it to its own
//! subscribers, and what players send reaches the game server from
//! whichever relay they are on.

mod address;
mod error;
mod event;
mod group;
mod interest;
mod join;
mod receiver;
mod relay;
mod sender;

pub use address::{ClientAddress, RelayId};
pub use error::{RelayFailure, RelayGroupError, RelayNotConnected};
pub use event::{GroupDelivery, RelayGroupEvent};
pub use group::RelayGroup;
pub use receiver::RelayGroupReceiver;
pub use relay::GroupRelay;
pub use sender::RelayGroupSender;

#[cfg(test)]
#[path = "../../tests/relay_group/mod.rs"]
mod tests;
