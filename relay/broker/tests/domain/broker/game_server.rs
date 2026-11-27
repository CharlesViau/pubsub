//! Rules the broker enforces for a game: who sent a message, who is online,
//! which topics exist at runtime, and messages addressed to one client.

use crate::fixtures::authentication::SUBJECT;
use crate::fixtures::game_broker::*;
use broker::{
    ClientDisconnectReason, ClientDisconnectionError, ClientId, PublicationPermissionError,
    Reliability, RequestPublishError, SubscriptionError, TopicId, TopicManagementError,
};

#[test]
fn a_request_is_stamped_with_its_requester_even_when_it_names_another_sender() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    broker.subscribe(SERVICE, A_TOPIC).unwrap();
    broker
        .request_grant_publication(SERVICE, PLAYER, A_TOPIC)
        .unwrap();
    let forged = a_message(A_TOPIC, Reliability::Reliable).with_sender(ANOTHER_PLAYER);

    broker.request_publish(PLAYER, forged).unwrap();
    dispatch(&mut broker, A_TOPIC);

    assert_eq!(
        received(&mut broker, SERVICE),
        [(A_TOPIC, Some(PLAYER), "payload".to_owned())]
    );
}

#[test]
fn a_message_encoded_for_its_requester_is_delivered_with_those_bytes() {
    let mut broker = a_game_broker();
    broker.subscribe(SERVICE, A_TOPIC).unwrap();
    let message = a_message_encoded_for(A_TOPIC, SERVICE);
    let encoded = message.encoded_with(&GameMessageEncoder).unwrap();

    broker.request_publish(SERVICE, message).unwrap();
    dispatch(&mut broker, A_TOPIC);

    assert_eq!(
        frames_received(&mut broker, SERVICE)[0].as_ptr(),
        encoded.as_ptr()
    );
}

#[test]
fn bytes_encoded_for_another_sender_are_never_delivered() {
    let mut broker = a_game_broker();
    broker.subscribe(SERVICE, A_TOPIC).unwrap();

    broker
        .request_publish(SERVICE, a_message_encoded_for(A_TOPIC, ANOTHER_PLAYER))
        .unwrap();
    dispatch(&mut broker, A_TOPIC);

    assert_eq!(
        frames_received(&mut broker, SERVICE),
        [encoded_message(
            A_TOPIC,
            Some(SERVICE),
            Reliability::Reliable,
            b"payload"
        )]
    );
}

#[test]
fn a_direct_message_keeps_its_bytes_only_when_encoded_for_the_direct_topic() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    let message = a_message_encoded_for(DIRECT, SERVICE);
    let encoded = message.encoded_with(&GameMessageEncoder).unwrap();

    broker
        .request_send_to_client(SERVICE, PLAYER, message)
        .unwrap();
    broker
        .request_send_to_client(SERVICE, PLAYER, a_message_encoded_for(A_TOPIC, SERVICE))
        .unwrap();
    let received = frames_received(&mut broker, PLAYER);

    assert_eq!(
        (received[0].as_ptr(), received),
        (
            encoded.as_ptr(),
            (0..2)
                .map(|_| encoded_message(DIRECT, Some(SERVICE), Reliability::Reliable, b"payload"))
                .collect::<Vec<_>>()
        )
    );
}

#[test]
fn republishing_with_the_same_sender_uses_the_changed_payload() {
    let mut broker = a_game_broker();
    broker.subscribe(SERVICE, A_TOPIC).unwrap();
    let mut message = a_message_encoded_for(A_TOPIC, SERVICE);
    message.set_payload(b"updated".to_vec());

    broker.request_publish(SERVICE, message).unwrap();
    dispatch(&mut broker, A_TOPIC);

    assert_eq!(
        frames_received(&mut broker, SERVICE),
        [encoded_message(
            A_TOPIC,
            Some(SERVICE),
            Reliability::Reliable,
            b"updated"
        )]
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

#[test]
fn a_service_disconnects_a_player_and_everyone_is_told_why() {
    let mut broker = a_game_broker();
    broker.request_subscribe(SERVICE, PRESENCE).unwrap();
    let connection = connect_player_recording_its_connection(&mut broker, PLAYER);

    let disconnected = broker.request_disconnect_client(SERVICE, PLAYER);

    assert_eq!(
        (
            disconnected,
            connection.close_reasons(),
            is_connected(&mut broker, PLAYER),
            received(&mut broker, SERVICE),
        ),
        (
            Ok(()),
            vec![ClientDisconnectReason::DisconnectedByService],
            false,
            vec![
                (PRESENCE, None, format!("+{}:{SUBJECT}", PLAYER.0)),
                (
                    PRESENCE,
                    None,
                    format!("-{}:DisconnectedByService", PLAYER.0)
                ),
            ]
        )
    );
}

#[test]
fn only_a_service_may_disconnect_and_only_a_connected_player_can_be_disconnected() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    connect_player(&mut broker, ANOTHER_PLAYER);
    connect_service(&mut broker, ANOTHER_SERVICE);

    let outcomes = [
        broker.request_disconnect_client(PLAYER, ANOTHER_PLAYER),
        broker.request_disconnect_client(SERVICE, ANOTHER_SERVICE),
        broker.request_disconnect_client(SERVICE, NOBODY),
        broker.request_disconnect_client(NOBODY, PLAYER),
    ];
    let still_connected =
        [PLAYER, ANOTHER_PLAYER, ANOTHER_SERVICE].map(|client| is_connected(&mut broker, client));

    assert_eq!(
        (outcomes, still_connected),
        (
            [
                Err(ClientDisconnectionError::Unauthorized(PLAYER)),
                Err(ClientDisconnectionError::NotAPlayer(ANOTHER_SERVICE)),
                Err(ClientDisconnectionError::ClientNotConnected(NOBODY)),
                Err(ClientDisconnectionError::ClientNotConnected(NOBODY)),
            ],
            [true, true, true]
        )
    );
}

#[test]
fn a_player_that_was_disconnected_cannot_be_disconnected_again() {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    broker.request_disconnect_client(SERVICE, PLAYER).unwrap();

    let again = broker.request_disconnect_client(SERVICE, PLAYER);

    assert_eq!(
        again,
        Err(ClientDisconnectionError::ClientNotConnected(PLAYER))
    );
}
