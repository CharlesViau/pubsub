//! A game server that uses several relays as one.

use super::{Presence, Relay, complete, presence_in};
use communication::{
    ClientAddress, GroupDelivery, RelayGroup, RelayGroupEvent, RelayGroupReceiver,
    RelayGroupSender, RelayId, TopicId,
};

pub const AN_INPUT_FROM_ALICE: &[u8] = b"an input from alice";
pub const AN_INPUT_FROM_BOB: &[u8] = b"an input from bob";
pub const A_MESSAGE_FOR_ALICE: &[u8] = b"a message for alice";
pub const A_MESSAGE_FOR_BOB: &[u8] = b"a message for bob";
pub const FIRST_RELAY: RelayId = RelayId(0);
pub const SECOND_RELAY: RelayId = RelayId(1);
/// The number a relay gets when it joins a group that has already had two.
pub const THIRD_RELAY: RelayId = RelayId(2);

/// Connects one game server to every relay given, in that order.
pub async fn a_game_server_on(relays: &[&Relay]) -> (RelayGroupSender, RelayGroupReceiver) {
    let mut connections = Vec::new();
    for relay in relays {
        connections.push(relay.service().await);
    }
    RelayGroup::open(connections)
}

/// The next delivery from any relay of the group.
pub async fn next_delivery(game_server: &mut RelayGroupReceiver) -> GroupDelivery {
    match complete(game_server.receive()).await {
        Some(RelayGroupEvent::Delivery(delivery)) => delivery,
        other => panic!("a delivery was expected, not {other:?}"),
    }
}

/// The next presence event, with the address of the client it is about.
pub async fn next_group_presence(game_server: &mut RelayGroupReceiver) -> (RelayId, Presence) {
    let delivery = next_delivery(game_server).await;
    assert_eq!(delivery.topic_id, TopicId::PRESENCE);
    (delivery.relay, presence_in(&delivery.payload))
}

/// Waits until the group reports that it lost a relay.
pub async fn next_lost_relay(game_server: &mut RelayGroupReceiver) -> RelayId {
    loop {
        match complete(game_server.receive()).await {
            Some(RelayGroupEvent::RelayLost { relay, .. }) => return relay,
            Some(RelayGroupEvent::Delivery(_)) => {}
            None => panic!("the group ended before it reported a lost relay"),
        }
    }
}

pub fn on(relay: RelayId, client: communication::ClientId) -> ClientAddress {
    ClientAddress { relay, client }
}
