//! The story the demo tells, act by act.

use crate::cast::{Player, Problem, Relay, soon};
use crate::position::{BYTES_IN_MEMORY, PositionUpdate};
use crate::stage::{Stage, explain, say};
use communication::{
    GroupDelivery, PresenceEvent, RelayGroup, RelayGroupEvent, RelayGroupReceiver,
    RelayGroupSender, RelayId, TopicId,
};

const FOREST: TopicId = TopicId(1);
const CAVE: TopicId = TopicId(2);
const INPUTS: TopicId = TopicId(3);
const TOPICS: [(TopicId, &str); 3] = [(FOREST, "Forest"), (CAVE, "Cave"), (INPUTS, "Inputs")];
const RELAY_A: RelayId = RelayId(0);
const RELAY_B: RelayId = RelayId(1);
const RELAY_NAMES: [&str; 2] = ["Relay A", "Relay B"];
const ZONE_SERVER: &str = "Zone server";
const AN_INPUT: &str = "move north";
const NEWS_OF_THE_FOREST: [&str; 3] = [
    "Alice picked up a sword",
    "Chloe opened the gate",
    "The gate closed again",
];
const A_PRIVATE_MESSAGE: &str = "You have 120 gold";
const AN_ENTITY_IN_THE_FOREST: PositionUpdate = PositionUpdate {
    entity: 7,
    position: [1234.57, 12.30, 876.54],
};

/// The zone server: one program connected to every relay.
struct ZoneServer {
    says: RelayGroupSender,
    hears: RelayGroupReceiver,
}

struct Players {
    alice: Player,
    bob: Player,
    chloe: Player,
}

pub async fn tell(stage: &mut Stage) -> Result<(), Problem> {
    let relays = the_relays_start(stage).await?;
    let mut zone = the_zone_server_connects(stage, &relays).await?;
    let mut players = players_arrive(stage, &relays, &mut zone).await?;
    the_zone_server_places_the_players(stage, &mut zone, &players).await?;
    a_position_is_sent_without_retry(stage, &mut zone, &mut players).await?;
    a_player_sends_an_input(stage, &mut zone, &mut players).await?;
    some_messages_must_arrive(stage, &mut zone, &mut players).await?;
    the_zone_server_removes_a_player(stage, &mut zone, &mut players).await?;
    everything_closes(stage, relays, zone, players).await
}

async fn the_relays_start(stage: &mut Stage) -> Result<[Relay; 2], Problem> {
    stage.act("The relays start").await;
    let relays = [Relay::start(RELAY_NAMES[0])?, Relay::start(RELAY_NAMES[1])?];
    for relay in &relays {
        let address = relay.address()?;
        say!(
            stage,
            relay.name,
            "listens on {address} (UDP, QUIC, TLS 1.3)"
        );
    }
    explain!(
        stage,
        "A relay knows nothing about the game. It passes bytes along by topic."
    );
    Ok(relays)
}

async fn the_zone_server_connects(
    stage: &mut Stage,
    relays: &[Relay; 2],
) -> Result<ZoneServer, Problem> {
    stage.act("The zone server connects to every relay").await;
    let connections = vec![
        relays[0].admit_service().await?,
        relays[1].admit_service().await?,
    ];
    let (says, hears) = RelayGroup::open(connections);
    let mut zone = ZoneServer { says, hears };
    say!(
        stage,
        ZONE_SERVER,
        "is admitted by Relay A and Relay B on its certificate"
    );
    soon("the presence topic", zone.says.subscribe(TopicId::PRESENCE)).await??;
    for (topic, name) in TOPICS {
        soon("a new topic", zone.says.create_topic(topic)).await??;
        say!(stage, ZONE_SERVER, "creates topic {}: {name}", topic.0);
    }
    soon("the inputs topic", zone.says.subscribe(INPUTS)).await??;
    explain!(
        stage,
        "A game server shows a certificate, a player shows a token."
    );
    explain!(stage, "Topics are created while the relays run.");
    Ok(zone)
}

async fn players_arrive(
    stage: &mut Stage,
    relays: &[Relay; 2],
    zone: &mut ZoneServer,
) -> Result<Players, Problem> {
    stage.act("Players arrive").await;
    let players = Players {
        alice: relays[0].admit_player("Alice", RELAY_A).await?,
        bob: relays[0].admit_player("Bob", RELAY_A).await?,
        chloe: relays[1].admit_player("Chloe", RELAY_B).await?,
    };
    for player in [&players.alice, &players.bob, &players.chloe] {
        let (relay, client) = (relay_name(player.relay), player.id.0);
        say!(
            stage,
            player.name,
            "shows a token to {relay}, which calls this connection client {client}"
        );
    }
    for _ in 0..3 {
        let news = zone.is_told_of_presence().await?;
        if let PresenceEvent::Connected(arrival) = PresenceEvent::decode(&news.payload)? {
            let (who, relay, client) =
                (arrival.subject, relay_name(news.relay), arrival.client_id.0);
            say!(
                stage,
                ZONE_SERVER,
                "is told that {who} arrived on {relay} as client {client}"
            );
        }
    }
    explain!(stage, "A player keeps one connection, to one relay.");
    explain!(
        stage,
        "The zone server learns who is where from the relays."
    );
    Ok(players)
}

async fn the_zone_server_places_the_players(
    stage: &mut Stage,
    zone: &mut ZoneServer,
    players: &Players,
) -> Result<(), Problem> {
    stage.act("The zone server places the players").await;
    let places = [
        (&players.alice, FOREST),
        (&players.chloe, FOREST),
        (&players.bob, CAVE),
    ];
    for (player, area) in places {
        let mut relay = zone.says.relay(player.relay)?;
        soon("a subscription", relay.subscribe_client(player.id, area)).await??;
        soon("a permission", relay.grant_publication(player.id, INPUTS)).await??;
    }
    say!(
        stage,
        ZONE_SERVER,
        "puts Alice and Chloe in the Forest, and Bob in the Cave"
    );
    for (area, name) in [(FOREST, "Forest"), (CAVE, "Cave")] {
        let concerned = names_of(&zone.says.relays_concerned_by(area));
        say!(
            stage,
            ZONE_SERVER,
            "relays with someone in the {name}: {concerned}"
        );
    }
    explain!(
        stage,
        "Players do not choose what they hear. The zone server subscribes them."
    );
    Ok(())
}

async fn a_position_is_sent_without_retry(
    stage: &mut Stage,
    zone: &mut ZoneServer,
    players: &mut Players,
) -> Result<(), Problem> {
    stage.act("A position is sent, without retry").await;
    let PositionUpdate {
        entity,
        position: [x, y, z],
    } = AN_ENTITY_IN_THE_FOREST;
    let sent = AN_ENTITY_IN_THE_FOREST.to_bytes()?;
    let size = sent.len();
    say!(
        stage,
        ZONE_SERVER,
        "entity {entity} is at ({x:.2}, {y:.2}, {z:.2}): {BYTES_IN_MEMORY} bytes of numbers"
    );
    soon(
        "a datagram to leave",
        zone.says.publish_unreliable(FOREST, &sent),
    )
    .await??;
    say!(
        stage,
        ZONE_SERVER,
        "sends {size} bytes to the Forest: 1 for the entity, 2 for each axis"
    );
    let mut envelope = None;
    for player in [&mut players.alice, &mut players.chloe] {
        let Some(received) = player.hears().await? else {
            say!(
                stage,
                player.name,
                "receives nothing: this one was lost, which is allowed"
            );
            continue;
        };
        let PositionUpdate {
            entity,
            position: [x, y, z],
        } = PositionUpdate::from_bytes(&received.payload)?;
        let size = received.payload.len();
        say!(
            stage,
            player.name,
            "receives {size} bytes: entity {entity} at ({x:.1}, {y:.1}, {z:.1})"
        );
        envelope =
            Some(varint_bytes(u64::from(received.topic.0)) + varint_bytes(received.sender.0));
    }
    if players.bob.hears().await?.is_none() {
        say!(
            stage,
            players.bob.name,
            "receives nothing: he is in the Cave"
        );
    }
    if let Some(envelope) = envelope {
        explain!(
            stage,
            "The relay puts {envelope} bytes in front of those {size}: the topic and the sender."
        );
    }
    explain!(
        stage,
        "The position is rounded to 10 cm, so it arrives within 5 cm of the truth."
    );
    Ok(())
}

async fn a_player_sends_an_input(
    stage: &mut Stage,
    zone: &mut ZoneServer,
    players: &mut Players,
) -> Result<(), Problem> {
    stage.act("A player sends an input").await;
    let alice = &mut players.alice;
    let sending = alice
        .connection
        .publish_unreliable(INPUTS, AN_INPUT.as_bytes());
    soon("an input to leave", sending).await??;
    say!(
        stage,
        alice.name,
        "sends \"{AN_INPUT}\" to the Inputs topic"
    );
    match zone.is_told_on(INPUTS).await? {
        Some(input) => {
            let (text, client) = (String::from_utf8_lossy(&input.payload), input.sender.0);
            let relay = relay_name(input.relay);
            say!(
                stage,
                ZONE_SERVER,
                "receives \"{text}\" from client {client} on {relay}"
            );
        }
        None => say!(
            stage,
            ZONE_SERVER,
            "receives nothing: this one was lost, which is allowed"
        ),
    }
    explain!(
        stage,
        "The relay writes who sent it, from the checked connection."
    );
    explain!(stage, "Alice cannot pass for Bob.");
    Ok(())
}

async fn some_messages_must_arrive(
    stage: &mut Stage,
    zone: &mut ZoneServer,
    players: &mut Players,
) -> Result<(), Problem> {
    stage.act("Some messages must arrive").await;
    for news in NEWS_OF_THE_FOREST {
        soon(
            "a reliable message",
            zone.says.publish(FOREST, news.as_bytes()),
        )
        .await??;
        say!(stage, ZONE_SERVER, "tells the Forest, reliably: \"{news}\"");
    }
    for player in [&mut players.alice, &mut players.chloe] {
        let mut heard = Vec::new();
        for _ in NEWS_OF_THE_FOREST {
            let received = player
                .hears()
                .await?
                .ok_or("a reliable message did not arrive")?;
            heard.push(String::from_utf8_lossy(&received.payload).into_owned());
        }
        say!(
            stage,
            player.name,
            "receives, in order: {}",
            heard.join(" / ")
        );
    }
    let chloe = &mut players.chloe;
    let mut relay = zone.says.relay(chloe.relay)?;
    let telling = relay.send_to_client(chloe.id, A_PRIVATE_MESSAGE.as_bytes());
    soon("a private message", telling).await??;
    say!(
        stage,
        ZONE_SERVER,
        "tells Chloe alone: \"{A_PRIVATE_MESSAGE}\""
    );
    let received = chloe
        .hears()
        .await?
        .ok_or("the private message did not arrive")?;
    say!(
        stage,
        chloe.name,
        "receives \"{}\"",
        String::from_utf8_lossy(&received.payload)
    );
    explain!(
        stage,
        "A reliable message is sent again until it arrives, in order within its topic."
    );
    explain!(
        stage,
        "Each message chooses for itself: reliable, or fast and sent once."
    );
    Ok(())
}

async fn the_zone_server_removes_a_player(
    stage: &mut Stage,
    zone: &mut ZoneServer,
    players: &mut Players,
) -> Result<(), Problem> {
    stage.act("The zone server removes a player").await;
    let bob = &mut players.bob;
    let mut relay = zone.says.relay(bob.relay)?;
    soon("a disconnection", relay.disconnect_client(bob.id)).await??;
    say!(
        stage,
        ZONE_SERVER,
        "asks {} to disconnect Bob",
        relay_name(bob.relay)
    );
    let reason = bob.loses_the_connection().await?;
    say!(stage, bob.name, "loses his connection: {reason}");
    let news = zone.is_told_of_presence().await?;
    if let PresenceEvent::Disconnected { client_id, .. } = PresenceEvent::decode(&news.payload)? {
        let (client, relay) = (client_id.0, relay_name(news.relay));
        say!(
            stage,
            ZONE_SERVER,
            "is told that client {client} left {relay}"
        );
    }
    let concerned = names_of(&zone.says.relays_concerned_by(CAVE));
    say!(
        stage,
        ZONE_SERVER,
        "relays with someone in the Cave: {concerned}"
    );
    explain!(
        stage,
        "With nobody left in the Cave, what happens there is sent to no relay at all."
    );
    Ok(())
}

async fn everything_closes(
    stage: &mut Stage,
    relays: [Relay; 2],
    zone: ZoneServer,
    players: Players,
) -> Result<(), Problem> {
    stage.act("Everything closes").await;
    for relay in &relays {
        let totals = relay.totals();
        let (admitted, removed) = (
            totals.connections_accepted,
            totals.clients_disconnected_by_service,
        );
        say!(
            stage,
            relay.name,
            "admitted {admitted} connections and disconnected {removed} for the zone server"
        );
    }
    for player in [players.alice, players.chloe] {
        soon("a player to leave", player.connection.close()).await??;
    }
    soon("the zone server to leave", zone.says.close()).await??;
    for relay in relays {
        relay.stop().await?;
    }
    explain!(stage, "End of the demo.");
    Ok(())
}

impl ZoneServer {
    /// The next thing a relay tells the zone server about who is connected.
    async fn is_told_of_presence(&mut self) -> Result<GroupDelivery, Problem> {
        self.is_told_on(TopicId::PRESENCE)
            .await?
            .ok_or_else(|| "no relay said who is connected".into())
    }

    /// The next thing a relay passes to the zone server on `topic`, or
    /// `None` when none comes.
    async fn is_told_on(&mut self, topic: TopicId) -> Result<Option<GroupDelivery>, Problem> {
        loop {
            let Ok(event) = soon("a relay to speak", self.hears.receive()).await else {
                return Ok(None);
            };
            match event {
                Some(RelayGroupEvent::Delivery(delivery)) if delivery.topic_id == topic => {
                    return Ok(Some(delivery));
                }
                Some(RelayGroupEvent::Delivery(_)) => {}
                Some(RelayGroupEvent::RelayLost { relay, error }) => {
                    return Err(format!("{} was lost: {error}", relay_name(relay)).into());
                }
                None => return Err("the zone server stopped listening".into()),
            }
        }
    }
}

fn relay_name(relay: RelayId) -> &'static str {
    RELAY_NAMES
        .get(relay.0 as usize)
        .copied()
        .unwrap_or("another relay")
}

fn names_of(relays: &[RelayId]) -> String {
    if relays.is_empty() {
        return "none".to_owned();
    }
    let names: Vec<&str> = relays.iter().map(|&relay| relay_name(relay)).collect();
    names.join(" and ")
}

/// How many bytes the relay's variable-length numbers take for `value`:
/// seven bits of the number in each byte.
fn varint_bytes(mut value: u64) -> usize {
    let mut bytes = 1;
    while value >= 0x80 {
        value >>= 7;
        bytes += 1;
    }
    bytes
}
