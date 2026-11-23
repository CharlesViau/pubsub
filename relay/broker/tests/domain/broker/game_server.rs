//! Rules the broker enforces for a game: who sent a message, who is online,
//! which topics exist at runtime, and messages addressed to one client.

use crate::fixtures::authentication::{SUBJECT, an_authenticated_identity};
use crate::fixtures::client_connection::an_open_connection;
use broker::{
    Broker, BrokerSettings, Client, ClientId, ClientRole, Message, PresenceEncoder, PresenceNotice,
    PublicationPermissionError, Reliability, RequestPublishError, SubscriptionError, TopicId,
    TopicManagementError,
};

const SERVICE: ClientId = ClientId(1);
const PLAYER: ClientId = ClientId(2);
const ANOTHER_PLAYER: ClientId = ClientId(3);
const ANOTHER_SERVICE: ClientId = ClientId(4);
const A_TOPIC: TopicId = TopicId(10);
const A_RUNTIME_TOPIC: TopicId = TopicId(11);
const FIRST_RESERVED: TopicId = TopicId(1_000);
const DIRECT: TopicId = TopicId(1_001);
const PRESENCE: TopicId = TopicId(1_002);
const MAILBOX_CAPACITY: usize = 4;
const TOPIC_LIMIT: usize = 3;

/// Renders notices as text so the assertions read like a log.
struct TextPresence;

impl PresenceEncoder for TextPresence {
    fn encode(&self, notice: PresenceNotice<'_>) -> Option<Vec<u8>> {
        let text = match notice {
            PresenceNotice::Connected {
                client_id,
                identity,
            } => format!("+{}:{}", client_id.0, identity.subject()),
            PresenceNotice::Disconnected { client_id, reason } => {
                format!("-{}:{reason:?}", client_id.0)
            }
        };
        Some(text.into_bytes())
    }
}

fn a_game_broker() -> Broker {
    let mut broker = Broker::with_settings(BrokerSettings {
        first_reserved_topic: Some(FIRST_RESERVED),
        direct_topic: Some(DIRECT),
        max_topics: TOPIC_LIMIT,
        ..BrokerSettings::default()
    });
    broker.enable_presence(PRESENCE, Box::new(TextPresence));
    broker.register_topic(A_TOPIC, MAILBOX_CAPACITY);
    connect_service(&mut broker, SERVICE);
    broker
}

fn connect_service(broker: &mut Broker, client_id: ClientId) {
    assert!(broker.register_client(Client::new_with_connection(
        client_id,
        ClientRole::Service,
        MAILBOX_CAPACITY,
        an_open_connection(),
    )));
}

fn connect_player(broker: &mut Broker, client_id: ClientId) {
    assert!(
        broker.register_client(Client::new_authenticated_with_connection(
            client_id,
            an_authenticated_identity(),
            MAILBOX_CAPACITY,
            an_open_connection(),
        ))
    );
}

fn a_message(topic_id: TopicId, reliability: Reliability) -> Message {
    Message {
        topic_id,
        sender: None,
        wire_frame: Default::default(),
        reliability,
        payload: b"payload".to_vec(),
    }
}

fn dispatch(broker: &mut Broker, topic_id: TopicId) {
    while broker
        .dispatch_next_topic_message(topic_id)
        .unwrap()
        .is_some()
    {}
}

/// Everything waiting for `client_id`, as (topic, sender, payload text).
fn received(broker: &mut Broker, client_id: ClientId) -> Vec<(TopicId, Option<ClientId>, String)> {
    std::iter::from_fn(|| broker.take_next_message_for_client(client_id).ok()?)
        .map(|message| {
            (
                message.topic_id,
                message.sender,
                String::from_utf8_lossy(&message.payload).into_owned(),
            )
        })
        .collect()
}

fn is_connected(broker: &mut Broker, client_id: ClientId) -> bool {
    broker.take_next_message_for_client(client_id).is_ok()
}

#[test]
fn a_request_is_stamped_with_its_requester_even_when_it_names_another_sender() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    broker.subscribe(SERVICE, A_TOPIC).unwrap();
    broker
        .request_grant_publication(SERVICE, PLAYER, A_TOPIC)
        .unwrap();
    let forged = Message {
        sender: Some(ANOTHER_PLAYER),
        wire_frame: Default::default(),
        ..a_message(A_TOPIC, Reliability::Reliable)
    };

    broker.request_publish(PLAYER, forged).unwrap();
    dispatch(&mut broker, A_TOPIC);

    assert_eq!(
        received(&mut broker, SERVICE),
        [(A_TOPIC, Some(PLAYER), "payload".to_owned())]
    );
}

#[test]
fn presence_subscribers_hear_players_arrive_and_leave_but_not_services() {
    let mut broker = a_game_broker();
    broker.request_subscribe(SERVICE, PRESENCE).unwrap();

    connect_player(&mut broker, PLAYER);
    connect_service(&mut broker, ANOTHER_SERVICE);
    broker.disconnect(ANOTHER_SERVICE);
    broker.disconnect(PLAYER);

    assert_eq!(
        received(&mut broker, SERVICE),
        [
            (PRESENCE, None, format!("+{}:{SUBJECT}", PLAYER.0)),
            (PRESENCE, None, format!("-{}:Disconnected", PLAYER.0)),
        ]
    );
}

#[test]
fn a_new_presence_subscriber_first_hears_every_player_already_connected() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    connect_player(&mut broker, ANOTHER_PLAYER);

    broker.request_subscribe(SERVICE, PRESENCE).unwrap();
    let mut snapshot = received(&mut broker, SERVICE);
    snapshot.sort_by(|(_, _, first), (_, _, second)| first.cmp(second));

    assert_eq!(
        snapshot,
        [
            (PRESENCE, None, format!("+{}:{SUBJECT}", PLAYER.0)),
            (PRESENCE, None, format!("+{}:{SUBJECT}", ANOTHER_PLAYER.0)),
        ]
    );
}

#[test]
fn a_presence_snapshot_larger_than_the_subscriber_mailbox_disconnects_it() {
    let mut broker = a_game_broker();
    for player in 0..=MAILBOX_CAPACITY as u64 {
        connect_player(&mut broker, ClientId(100 + player));
    }

    broker.request_subscribe(SERVICE, PRESENCE).unwrap();

    assert!(!is_connected(&mut broker, SERVICE));
}

#[test]
fn only_services_may_watch_presence_and_nobody_may_write_to_reserved_topics() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);

    let shown_to_player = broker.request_subscribe_client(SERVICE, PLAYER, PRESENCE);
    let published = broker.request_publish(SERVICE, a_message(PRESENCE, Reliability::Reliable));
    let granted = broker.request_grant_publication(SERVICE, PLAYER, PRESENCE);

    assert!(matches!(
        (shown_to_player, published, granted),
        (
            Err(SubscriptionError::Unauthorized(SERVICE)),
            Err(RequestPublishError::Unauthorized {
                client_id: SERVICE,
                ..
            }),
            Err(PublicationPermissionError::Unauthorized(SERVICE))
        )
    ));
}

#[test]
fn runtime_topics_respect_the_requester_the_limit_and_the_reserved_range() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);

    let outcomes = [
        broker.request_create_topic(PLAYER, A_RUNTIME_TOPIC),
        broker.request_create_topic(SERVICE, FIRST_RESERVED),
        broker.request_create_topic(SERVICE, A_TOPIC),
        broker.request_create_topic(SERVICE, A_RUNTIME_TOPIC),
        broker.request_create_topic(SERVICE, TopicId(12)),
    ];

    assert_eq!(
        outcomes,
        [
            Err(TopicManagementError::Unauthorized(PLAYER)),
            Err(TopicManagementError::Reserved(FIRST_RESERVED)),
            Ok(false),
            Ok(true),
            Err(TopicManagementError::TopicLimitReached),
        ]
    );
}

#[test]
fn removing_a_topic_drops_its_subscriptions_and_publication_grants() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    broker.subscribe(SERVICE, A_TOPIC).unwrap();
    broker
        .request_grant_publication(SERVICE, PLAYER, A_TOPIC)
        .unwrap();

    broker.request_remove_topic(SERVICE, A_TOPIC).unwrap();
    let removed_again = broker.request_remove_topic(SERVICE, A_TOPIC);
    broker.request_create_topic(SERVICE, A_TOPIC).unwrap();
    let stale_grant = broker.request_publish(PLAYER, a_message(A_TOPIC, Reliability::Reliable));
    broker
        .request_publish(SERVICE, a_message(A_TOPIC, Reliability::Reliable))
        .unwrap();
    dispatch(&mut broker, A_TOPIC);

    assert!(matches!(
        (removed_again, stale_grant),
        (
            Err(TopicManagementError::TopicNotRegistered(A_TOPIC)),
            Err(RequestPublishError::Unauthorized {
                client_id: PLAYER,
                ..
            })
        )
    ));
    assert_eq!(received(&mut broker, SERVICE), []);
}

#[test]
fn a_direct_message_reaches_only_its_recipient_on_the_direct_topic() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    connect_player(&mut broker, ANOTHER_PLAYER);

    let from_service =
        broker.request_send_to_client(SERVICE, PLAYER, a_message(A_TOPIC, Reliability::Reliable));
    let from_player = broker.request_send_to_client(
        ANOTHER_PLAYER,
        PLAYER,
        a_message(A_TOPIC, Reliability::Reliable),
    );
    let to_nobody = broker.request_send_to_client(
        SERVICE,
        ClientId(999),
        a_message(A_TOPIC, Reliability::Reliable),
    );

    assert!(matches!(
        (from_service, from_player, to_nobody),
        (
            Ok(()),
            Err(RequestPublishError::Unauthorized {
                client_id: ANOTHER_PLAYER,
                ..
            }),
            Err(RequestPublishError::ClientNotConnected {
                client_id: ClientId(999),
                ..
            })
        )
    ));
    assert_eq!(
        (
            received(&mut broker, PLAYER),
            received(&mut broker, ANOTHER_PLAYER)
        ),
        (vec![(DIRECT, Some(SERVICE), "payload".to_owned())], vec![])
    );
}

#[test]
fn direct_messages_follow_the_mailbox_overflow_rules_of_topic_messages() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    for _ in 0..MAILBOX_CAPACITY {
        broker
            .request_send_to_client(SERVICE, PLAYER, a_message(A_TOPIC, Reliability::Reliable))
            .unwrap();
    }

    broker
        .request_send_to_client(SERVICE, PLAYER, a_message(A_TOPIC, Reliability::Unreliable))
        .unwrap();
    let after_unreliable_overflow = is_connected(&mut broker, PLAYER);
    for _ in 0..=MAILBOX_CAPACITY {
        let _ = broker.request_send_to_client(
            SERVICE,
            PLAYER,
            a_message(A_TOPIC, Reliability::Reliable),
        );
    }

    assert_eq!(
        (after_unreliable_overflow, is_connected(&mut broker, PLAYER)),
        (true, false)
    );
}
