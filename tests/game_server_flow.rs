//! The path a game uses end to end: game clients authenticate as players, a
//! game server connects as a service, and the relay carries traffic between
//! them while telling the game server who is who.

#[path = "fixtures/game_server_flow/mod.rs"]
mod fixtures;
#[path = "game_server_flow/several_relays.rs"]
mod several_relays;

use communication::{
    AuthenticationRejection, ClientId, DisconnectReason, DisconnectRejection, PublishRejection,
    ReceiveError, RequestError, SubscriptionRejection, TopicId, TopicRejection,
};
use fixtures::*;
use std::collections::HashMap;
use std::time::Duration;

#[tokio::test]
async fn a_delivery_names_the_connection_that_published_it() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;
    let mut another_player = relay.player("bob").await;
    game_server.subscribe(A_TOPIC).await.unwrap();
    for publisher in [&player, &another_player] {
        game_server
            .grant_publication(id_of(publisher), A_TOPIC)
            .await
            .unwrap();
    }

    player.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    let first_sender = complete(game_server.receive()).await.unwrap().sender;
    another_player.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    let second_sender = complete(game_server.receive()).await.unwrap().sender;
    let expected = (id_of(&player), id_of(&another_player));
    relay.close([game_server, player, another_player]).await;

    assert_eq!((first_sender, second_sender), expected);
}

#[tokio::test]
async fn a_publication_too_large_to_deliver_is_refused_and_its_subscribers_stay_connected() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;
    game_server.subscribe(A_TOPIC).await.unwrap();
    game_server
        .grant_publication(id_of(&player), A_TOPIC)
        .await
        .unwrap();
    let too_large_once_the_sender_is_added = the_largest_payload_a_publication_can_carry();

    let outcome = player
        .publish(A_TOPIC, &too_large_once_the_sender_is_added)
        .await;
    player.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    let heard_afterwards = complete(game_server.receive())
        .await
        .map(|delivery| delivery.payload.to_vec());
    let counted = relay.totals().publications_too_large;
    relay.close([game_server, player]).await;

    assert!(matches!(
        outcome,
        Err(RequestError::PublishRejected(PublishRejection::TooLarge))
    ));
    assert_eq!(heard_afterwards.ok().as_deref(), Some(A_PAYLOAD));
    assert_eq!(counted, 1);
}

#[tokio::test]
async fn a_direct_message_too_large_to_deliver_is_refused_and_its_player_stays_connected() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;
    let player_id = id_of(&player);
    let too_large_once_addressed = the_largest_payload_a_direct_message_can_carry(player_id);

    let outcome = game_server
        .send_to_client(player_id, &too_large_once_addressed)
        .await;
    game_server
        .send_to_client(player_id, A_PAYLOAD)
        .await
        .unwrap();
    let heard_afterwards = complete(player.receive())
        .await
        .map(|delivery| delivery.payload.to_vec());
    relay.close([game_server, player]).await;

    assert!(matches!(
        outcome,
        Err(RequestError::PublishRejected(PublishRejection::TooLarge))
    ));
    assert_eq!(heard_afterwards.ok().as_deref(), Some(A_PAYLOAD));
}

#[tokio::test]
async fn a_game_server_learns_who_connects_and_who_leaves() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    game_server.subscribe(TopicId::PRESENCE).await.unwrap();

    let player = relay.player("alice").await;
    let player_id = id_of(&player);
    let arrival = next_presence(&mut game_server).await;
    complete(player.close()).await.unwrap();
    let departure = next_presence(&mut game_server).await;
    relay.close([game_server]).await;

    assert_eq!(
        (arrival, departure),
        (
            connected(player_id, "alice"),
            Presence::Disconnected {
                client_id: player_id,
                reason: DisconnectReason::Closed,
            }
        )
    );
}

#[tokio::test]
async fn a_presence_subscription_starts_with_the_players_already_connected() {
    let relay = a_relay().build();
    let player = relay.player("alice").await;
    let mut game_server = relay.service().await;

    game_server.subscribe(TopicId::PRESENCE).await.unwrap();
    let snapshot = next_presence(&mut game_server).await;
    let expected = connected(id_of(&player), "alice");
    relay.close([game_server, player]).await;

    assert_eq!(snapshot, expected);
}

#[tokio::test]
async fn presence_is_neither_shown_to_players_nor_writable_by_clients() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let player = relay.player("alice").await;

    let shown_to_player = game_server
        .subscribe_client(id_of(&player), TopicId::PRESENCE)
        .await;
    let forged = game_server.publish(TopicId::PRESENCE, A_PAYLOAD).await;
    relay.close([game_server, player]).await;

    assert!(matches!(
        (shown_to_player, forged),
        (
            Err(RequestError::SubscriptionRejected(
                SubscriptionRejection::Unauthorized
            )),
            Err(RequestError::PublishRejected(
                PublishRejection::Unauthorized
            ))
        )
    ));
}

#[tokio::test]
async fn a_game_server_creates_and_removes_topics_at_runtime() {
    let relay = a_relay().without_startup_topics().build();
    let mut game_server = relay.service().await;

    let before_creation = game_server.subscribe(A_RUNTIME_TOPIC).await;
    game_server.create_topic(A_RUNTIME_TOPIC).await.unwrap();
    game_server.subscribe(A_RUNTIME_TOPIC).await.unwrap();
    game_server
        .publish(A_RUNTIME_TOPIC, A_PAYLOAD)
        .await
        .unwrap();
    let delivered = complete(game_server.receive()).await.unwrap().topic_id;
    game_server.remove_topic(A_RUNTIME_TOPIC).await.unwrap();
    let after_removal = game_server.publish(A_RUNTIME_TOPIC, A_PAYLOAD).await;
    relay.close([game_server]).await;

    assert!(matches!(
        (before_creation, delivered, after_removal),
        (
            Err(RequestError::SubscriptionRejected(
                SubscriptionRejection::TopicNotRegistered
            )),
            A_RUNTIME_TOPIC,
            Err(RequestError::PublishRejected(
                PublishRejection::TopicNotRegistered
            ))
        )
    ));
}

#[tokio::test]
async fn players_and_reserved_identifiers_cannot_manage_topics() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;

    let by_player = player.create_topic(A_RUNTIME_TOPIC).await;
    let reserved = game_server.create_topic(TopicId::DIRECT).await;
    let removed_by_player = player.remove_topic(A_TOPIC).await;
    relay.close([game_server, player]).await;

    assert!(matches!(
        (by_player, reserved, removed_by_player),
        (
            Err(RequestError::TopicRejected(TopicRejection::Unauthorized)),
            Err(RequestError::TopicRejected(TopicRejection::Reserved)),
            Err(RequestError::TopicRejected(TopicRejection::Unauthorized))
        )
    ));
}

#[tokio::test]
async fn a_game_server_disconnects_a_player_and_both_sides_learn_why() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    game_server.subscribe(TopicId::PRESENCE).await.unwrap();
    let mut player = relay.player("alice").await;
    let player_id = id_of(&player);
    let _arrival = next_presence(&mut game_server).await;

    game_server.disconnect_client(player_id).await.unwrap();
    let seen_by_player = complete(player.receive()).await.map(|_| ());
    let departure = next_presence(&mut game_server).await;
    let disconnected_again = game_server.disconnect_client(player_id).await;
    let counted = relay.totals().clients_disconnected_by_service;
    relay.close([game_server, player]).await;

    assert!(matches!(
        (seen_by_player, disconnected_again),
        (
            Err(ReceiveError::DisconnectedByService),
            Err(RequestError::DisconnectRejected(
                DisconnectRejection::ClientNotConnected
            ))
        )
    ));
    assert_eq!(
        (departure, counted),
        (
            Presence::Disconnected {
                client_id: player_id,
                reason: DisconnectReason::DisconnectedByService,
            },
            1
        )
    );
}

#[tokio::test]
async fn a_player_cannot_have_another_player_disconnected() {
    let relay = a_relay().build();
    let mut player = relay.player("alice").await;
    let mut another_player = relay.player("bob").await;

    let by_player = player.disconnect_client(id_of(&another_player)).await;
    let still_answered = another_player.subscribe(A_TOPIC).await;
    relay.close([player, another_player]).await;

    assert!(matches!(
        (by_player, still_answered),
        (
            Err(RequestError::DisconnectRejected(
                DisconnectRejection::Unauthorized
            )),
            Err(RequestError::SubscriptionRejected(
                SubscriptionRejection::Unauthorized
            ))
        )
    ));
}

#[tokio::test]
async fn a_game_server_reaches_one_player_directly() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;
    let mut bystander = relay.player("bob").await;
    let player_id = id_of(&player);

    game_server
        .send_to_client(player_id, A_PAYLOAD)
        .await
        .unwrap();
    let delivery = complete(player.receive()).await.unwrap();
    let received = (
        delivery.topic_id,
        delivery.sender != ClientId::RELAY,
        delivery.payload.to_vec(),
    );
    let from_player = bystander.send_to_client(player_id, A_PAYLOAD).await;
    relay.close([game_server, player, bystander]).await;

    assert_eq!(received, (TopicId::DIRECT, true, A_PAYLOAD.to_vec()));
    assert!(matches!(
        from_player,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_direct_datagram_reaches_its_player() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;

    game_server
        .send_to_client_unreliable(id_of(&player), A_PAYLOAD)
        .await
        .unwrap();
    let delivery = complete(player.receive()).await.unwrap();
    let received = (delivery.topic_id, delivery.payload.to_vec());
    relay.close([game_server, player]).await;

    assert_eq!(received, (TopicId::DIRECT, A_PAYLOAD.to_vec()));
}

#[tokio::test]
async fn a_refreshed_token_keeps_the_session_past_its_first_expiry() {
    let first_lifetime = Duration::from_millis(1500);
    let relay = a_relay().build();
    let mut player = relay
        .player_with_token(&a_token("alice", first_lifetime))
        .await;
    let player_id = id_of(&player);

    let refreshed = player
        .refresh_authentication(&a_token("alice", A_LONG_LIFETIME))
        .await;
    tokio::time::sleep(first_lifetime * 2).await;
    let still_served = player.publish(A_TOPIC, A_PAYLOAD).await;
    relay.close([player]).await;

    assert_eq!(refreshed.ok(), Some(player_id));
    assert!(matches!(
        still_served,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_session_without_a_refresh_still_ends_when_its_token_expires() {
    let lifetime = Duration::from_millis(1000);
    let relay = a_relay().build();
    let mut player = relay.player_with_token(&a_token("alice", lifetime)).await;

    tokio::time::sleep(lifetime * 2).await;
    let after_expiry = player.publish(A_TOPIC, A_PAYLOAD).await;
    relay.close([player]).await;

    assert!(matches!(
        after_expiry,
        Err(RequestError::AuthenticationExpired)
    ));
}

#[tokio::test]
async fn a_token_for_another_identity_cannot_take_over_the_session() {
    let relay = a_relay().build();
    let mut player = relay.player("alice").await;

    let takeover = player
        .refresh_authentication(&a_token("mallory", A_LONG_LIFETIME))
        .await;
    let still_served = player.publish(A_TOPIC, A_PAYLOAD).await;
    relay.close([player]).await;

    assert!(matches!(
        (takeover, still_served),
        (
            Err(RequestError::AuthenticationRejected(
                AuthenticationRejection::InvalidCredentials
            )),
            Err(RequestError::PublishRejected(
                PublishRejection::Unauthorized
            ))
        )
    ));
}

#[tokio::test]
async fn a_player_beyond_its_publish_rate_is_rejected() {
    let relay = a_relay().with_player_publish_rate(1, 2).build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;
    game_server
        .grant_publication(id_of(&player), A_TOPIC)
        .await
        .unwrap();

    let within_burst = [
        player.publish(A_TOPIC, A_PAYLOAD).await.is_ok(),
        player.publish(A_TOPIC, A_PAYLOAD).await.is_ok(),
    ];
    let beyond_burst = player.publish(A_TOPIC, A_PAYLOAD).await;
    let unlimited_service = [
        game_server.publish(A_TOPIC, A_PAYLOAD).await.is_ok(),
        game_server.publish(A_TOPIC, A_PAYLOAD).await.is_ok(),
        game_server.publish(A_TOPIC, A_PAYLOAD).await.is_ok(),
    ];
    relay.close([game_server, player]).await;

    assert_eq!((within_burst, unlimited_service), ([true; 2], [true; 3]));
    assert!(matches!(
        beyond_burst,
        Err(RequestError::PublishRejected(PublishRejection::RateLimited))
    ));
}

#[tokio::test]
async fn a_batch_is_published_in_order_and_reports_each_outcome() {
    const PUBLICATIONS: u8 = 150;
    const REJECTED: usize = 75;
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut subscriber = relay.service().await;
    subscriber.subscribe(A_TOPIC).await.unwrap();
    let payloads: Vec<[u8; 1]> = (0..PUBLICATIONS).map(|sequence| [sequence]).collect();
    let batch: Vec<(TopicId, &[u8])> = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| {
            let topic = if index == REJECTED {
                A_RUNTIME_TOPIC
            } else {
                A_TOPIC
            };
            (topic, payload.as_slice())
        })
        .collect();

    let nothing = game_server.publish_batch(&[]).await.unwrap();
    let outcomes = game_server.publish_batch(&batch).await.unwrap();
    let mut received = Vec::new();
    while received.len() < batch.len() - 1 {
        received.push(complete(subscriber.receive()).await.unwrap().payload[0]);
    }
    relay.close([game_server, subscriber]).await;

    let accepted: Vec<u8> = (0..PUBLICATIONS)
        .filter(|sequence| usize::from(*sequence) != REJECTED)
        .collect();
    assert!(nothing.is_empty());
    assert_eq!(
        outcomes
            .iter()
            .enumerate()
            .filter(|(_, outcome)| outcome.is_err())
            .map(|(index, outcome)| (index, *outcome))
            .collect::<Vec<_>>(),
        [(REJECTED, Err(PublishRejection::TopicNotRegistered))]
    );
    assert_eq!(received, accepted);
}

#[tokio::test]
async fn reliable_lanes_keep_every_topic_in_its_own_order() {
    const TOPICS: [TopicId; 4] = [TopicId(8), TopicId(9), TopicId(10), TopicId(11)];
    const ROUNDS: u8 = 40;
    let relay = a_relay().with_reliable_lanes(TOPICS.len()).build();
    let mut game_server = relay.service().await;
    let mut subscriber = relay.service().await;
    for topic in TOPICS {
        game_server.create_topic(topic).await.unwrap();
        subscriber.subscribe(topic).await.unwrap();
    }
    let payloads: Vec<[u8; 1]> = (0..ROUNDS).map(|round| [round]).collect();
    let batch: Vec<(TopicId, &[u8])> = payloads
        .iter()
        .flat_map(|payload| TOPICS.map(|topic| (topic, payload.as_slice())))
        .collect();

    let outcomes = game_server.publish_batch(&batch).await.unwrap();
    let mut rounds_by_topic: HashMap<TopicId, Vec<u8>> = HashMap::new();
    for _ in 0..batch.len() {
        let delivery = complete(subscriber.receive()).await.unwrap();
        rounds_by_topic
            .entry(delivery.topic_id)
            .or_default()
            .push(delivery.payload[0]);
    }
    relay.close([game_server, subscriber]).await;

    let in_order: Vec<u8> = (0..ROUNDS).collect();
    assert!(outcomes.iter().all(Result::is_ok));
    assert_eq!(
        TOPICS.map(|topic| rounds_by_topic.remove(&topic)),
        [(); 4].map(|()| Some(in_order.clone()))
    );
}

#[tokio::test]
async fn each_reliable_lane_travels_on_its_own_stream() {
    let (first_lane_topic, second_lane_topic) = (TopicId(2), TopicId(3));
    let relay = a_relay().with_reliable_lanes(2).build();
    let mut game_server = relay.service().await;
    let mut subscriber = relay.service_accepting_streams(1).await;
    for topic in [first_lane_topic, second_lane_topic] {
        game_server.create_topic(topic).await.unwrap();
        subscriber.subscribe(topic).await.unwrap();
    }

    game_server
        .publish(first_lane_topic, A_PAYLOAD)
        .await
        .unwrap();
    let on_the_open_lane = complete(subscriber.receive()).await.unwrap().topic_id;
    game_server
        .publish(second_lane_topic, A_PAYLOAD)
        .await
        .unwrap();
    let on_the_refused_lane =
        tokio::time::timeout(Duration::from_millis(400), subscriber.receive()).await;
    let arrived_on_refused_lane = on_the_refused_lane.is_ok();
    relay.close([game_server, subscriber]).await;

    assert_eq!(
        (on_the_open_lane, arrived_on_refused_lane),
        (first_lane_topic, false),
        "the second lane needs a second stream, which this subscriber does not allow"
    );
}

#[tokio::test]
async fn a_receiver_that_is_already_waiting_is_woken_by_its_first_reliable_delivery() {
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let mut subscriber = relay.service().await;
    subscriber.subscribe(A_TOPIC).await.unwrap();

    let waiting = tokio::spawn(async move {
        let payload = complete(subscriber.receive())
            .await
            .unwrap()
            .payload
            .to_vec();
        (subscriber, payload)
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    game_server.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    let (subscriber, payload) = waiting.await.unwrap();
    relay.close([game_server, subscriber]).await;

    assert_eq!(payload, A_PAYLOAD);
}

#[tokio::test]
async fn connections_that_never_authenticate_cannot_take_the_slots_of_real_clients() {
    let relay = a_relay().with_max_pending_connections(1).build();
    let player = relay.player("alice").await;
    let another_player = relay.player("bob").await;

    let silent = relay.a_connection_that_never_authenticates().await;
    let while_the_slot_is_held = relay.admits_player("carol").await.is_some();
    silent.close(0_u32.into(), b"gave up");
    let mut after_it_left = None;
    for _ in 0..40 {
        after_it_left = relay.admits_player("carol").await;
        if after_it_left.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let refused = relay.totals().connections_refused;
    let admitted_after = after_it_left.is_some();
    relay
        .close([player, another_player].into_iter().chain(after_it_left))
        .await;

    assert_eq!(
        (while_the_slot_is_held, admitted_after, refused >= 1),
        (false, true, true),
        "authenticated players keep their connections while one silent connection \
         holds the only admission slot"
    );
}

#[tokio::test]
async fn the_relay_counts_connections_and_the_publications_it_turns_away() {
    let relay = a_relay().with_player_publish_rate(1, 1).build();
    let mut game_server = relay.service().await;
    let mut player = relay.player("alice").await;
    game_server
        .grant_publication(id_of(&player), A_TOPIC)
        .await
        .unwrap();

    player.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    let _ = player.publish(A_TOPIC, A_PAYLOAD).await;
    let _ = player.publish(A_TOPIC, A_PAYLOAD).await;
    let totals = relay.totals();
    relay.close([game_server, player]).await;

    assert_eq!(
        (
            totals.connections_accepted,
            totals.publications_rate_limited,
            totals.connections_refused
        ),
        (2, 2, 0)
    );
}

#[tokio::test]
async fn keep_alives_carry_a_quiet_connection_past_the_idle_timeout() {
    let idle_timeout = Duration::from_millis(900);
    let relay = a_relay()
        .with_liveness(Some(Duration::from_millis(250)), idle_timeout)
        .build();
    let mut game_server = relay.service().await;

    tokio::time::sleep(idle_timeout * 3).await;
    let after_silence = game_server.create_topic(A_RUNTIME_TOPIC).await;
    relay.close([game_server]).await;

    assert!(after_silence.is_ok(), "{after_silence:?}");
}

#[tokio::test]
async fn without_keep_alives_a_quiet_connection_is_dropped() {
    let idle_timeout = Duration::from_millis(900);
    let relay = a_relay().with_liveness(None, idle_timeout).build();
    let mut game_server = relay.service().await;

    tokio::time::sleep(idle_timeout * 3).await;
    let after_silence = game_server.create_topic(A_RUNTIME_TOPIC).await;
    relay.close([game_server]).await;

    assert!(after_silence.is_err());
}

/// Not a pass/fail check: prints how many reliable publications per second
/// one connection achieves one at a time and in batches.
/// Run with `cargo test --release --test game_server_flow measure -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement, run on demand"]
async fn measure_reliable_publication_rates() {
    const PUBLICATIONS: usize = 20_000;
    let relay = a_relay().build();
    let mut game_server = relay.service().await;
    let batch: Vec<(TopicId, &[u8])> = vec![(A_TOPIC, A_PAYLOAD); PUBLICATIONS];

    let started = std::time::Instant::now();
    for &(topic, payload) in &batch {
        game_server.publish(topic, payload).await.unwrap();
    }
    let one_at_a_time = PUBLICATIONS as f64 / started.elapsed().as_secs_f64();
    let started = std::time::Instant::now();
    let outcomes = game_server.publish_batch(&batch).await.unwrap();
    let batched = PUBLICATIONS as f64 / started.elapsed().as_secs_f64();
    relay.close([game_server]).await;

    assert!(outcomes.iter().all(Result::is_ok));
    println!(
        "reliable publications per second on loopback: {one_at_a_time:.0} one at a time, \
         {batched:.0} batched ({:.1}x)",
        batched / one_at_a_time
    );
}
