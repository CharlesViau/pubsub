use crate::ClientId;

/// One relay of a group, numbered in the order the relays joined it.
///
/// A number is never reused. A relay that is lost and connected to again
/// joins under a new number, so an address that names a player of the lost
/// relay can never reach a different player who was given the same client
/// identifier after the restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelayId(pub u32);

/// A client as a game server names it across several relays. Client
/// identifiers alone are unique only within the relay that assigned them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientAddress {
    pub relay: RelayId,
    pub client: ClientId,
}
