//! One game server over several relays. Players are spread over the relays;
//! the game server reaches all of them, tells them apart, and keeps going
//! when a relay is lost.

use crate::fixtures::relay_group::*;
use crate::fixtures::*;
use communication::{
    DisconnectReason, ReceiveError, RelayFailure, RelayGroup, RelayGroupError, RelayNotConnected,
    RequestError, SubscriptionRejection, TopicId,
};

#[tokio::test]
async fn a_publication_reaches_the_players_of_every_relay() {
    let (first, second) = (a_relay().build(), a_relay().build());
    let (mut game_server, _events) = a_game_server_on(&[&first, &second]).await;
    let mut alice = first.player("alice").await;
    let mut bob = second.player("bob").await;
    for (relay, player) in [(FIRST_RELAY, &alice), (SECOND_RELAY, &bob)] {
        game_server
            .relay(relay)
            .unwrap()
            .subscribe_client(id_of(player), A_TOPIC)
            .await
            .unwrap();
    }

    let publishing = tokio::spawn(async move {
        let published = game_server.publish(A_TOPIC, A_PAYLOAD).await;
        (game_server, published)
    });
    let received = [
        complete(alice.receive()).await.unwrap().payload.to_vec(),
        complete(bob.receive()).await.unwrap().payload.to_vec(),
    ];
    let (game_server, published) = complete(publishing).await.unwrap();
    game_server.close().await.unwrap();
    first.close([alice]).await;
    second.close([bob]).await;

    assert!(published.is_ok());
    assert_eq!(received, [A_PAYLOAD, A_PAYLOAD]);
}

#[tokio::test]
async fn a_datagram_reaches_the_players_of_every_relay() {
    let (first, second) = (a_relay().build(), a_relay().build());
    let (mut game_server, _events) = a_game_server_on(&[&first, &second]).await;
    let mut alice = first.player("alice").await;
    let mut bob = second.player("bob").await;
    for (relay, player) in [(FIRST_RELAY, &alice), (SECOND_RELAY, &bob)] {
        game_server
            .relay(relay)
            .unwrap()
            .subscribe_client(id_of(player), A_TOPIC)
            .await
            .unwrap();
    }

    game_server
        .publish_unreliable(A_TOPIC, A_PAYLOAD)
        .await
        .unwrap();
    let received = [
        complete(alice.receive()).await.unwrap().payload.to_vec(),
        complete(bob.receive()).await.unwrap().payload.to_vec(),
    ];
    game_server.close().await.unwrap();
    first.close([alice]).await;
    second.close([bob]).await;

    assert_eq!(received, [A_PAYLOAD, A_PAYLOAD]);
}

#[tokio::test]
async fn players_given_the_same_identifier_by_two_relays_are_told_apart() {
    let (first, second) = (a_relay().build(), a_relay().build());
    let (mut game_server, mut events) = a_game_server_on(&[&first, &second]).await;
    let mut alice = first.player("alice").await;
    let mut bob = second.player("bob").await;
    let (shared_id, bob_id) = (id_of(&alice), id_of(&bob));
    game_server.subscribe(A_TOPIC).await.unwrap();
    for relay in [FIRST_RELAY, SECOND_RELAY] {
        game_server
            .relay(relay)
            .unwrap()
            .grant_publication(shared_id, A_TOPIC)
            .await
            .unwrap();
    }

    alice.publish(A_TOPIC, AN_INPUT_FROM_ALICE).await.unwrap();
    let from_alice = next_delivery(&mut events).await;
    bob.publish(A_TOPIC, AN_INPUT_FROM_BOB).await.unwrap();
    let from_bob = next_delivery(&mut events).await;
    for (relay, message) in [
        (SECOND_RELAY, A_MESSAGE_FOR_BOB),
        (FIRST_RELAY, A_MESSAGE_FOR_ALICE),
    ] {
        game_server
            .relay(relay)
            .unwrap()
            .send_to_client(shared_id, message)
            .await
            .unwrap();
    }
    let direct = [
        complete(alice.receive()).await.unwrap().payload.to_vec(),
        complete(bob.receive()).await.unwrap().payload.to_vec(),
    ];
    game_server.close().await.unwrap();
    first.close([alice]).await;
    second.close([bob]).await;

    assert_eq!(
        bob_id, shared_id,
        "both relays number their first player alike"
    );
    assert_eq!(
        (
            from_alice.sender_address(),
            from_alice.payload.as_slice(),
            from_bob.sender_address(),
            from_bob.payload.as_slice(),
            direct
        ),
        (
            Some(on(FIRST_RELAY, shared_id)),
            AN_INPUT_FROM_ALICE,
            Some(on(SECOND_RELAY, shared_id)),
            AN_INPUT_FROM_BOB,
            [A_MESSAGE_FOR_ALICE.to_vec(), A_MESSAGE_FOR_BOB.to_vec()]
        )
    );
}

#[tokio::test]
async fn the_same_account_on_two_relays_is_resolved_by_disconnecting_the_older_session() {
    let (first, second) = (a_relay().build(), a_relay().build());
    let (mut game_server, mut events) = a_game_server_on(&[&first, &second]).await;
    game_server.subscribe(TopicId::PRESENCE).await.unwrap();
    let mut older = first.player("alice").await;
    let older_id = id_of(&older);
    let (older_relay, older_arrival) = next_group_presence(&mut events).await;
    let mut newer = second.player("alice").await;
    let (newer_relay, _newer_arrival) = next_group_presence(&mut events).await;

    game_server
        .relay(older_relay)
        .unwrap()
        .disconnect_client(older_id)
        .await
        .unwrap();
    let seen_by_older = complete(older.receive()).await.map(|_| ());
    let departure = next_group_presence(&mut events).await;
    let newer_is_still_answered = newer.subscribe(A_TOPIC).await;
    game_server.close().await.unwrap();
    first.close([older]).await;
    second.close([newer]).await;

    assert!(matches!(
        (seen_by_older, newer_is_still_answered),
        (
            Err(ReceiveError::DisconnectedByService),
            Err(RequestError::SubscriptionRejected(
                SubscriptionRejection::Unauthorized
            ))
        )
    ));
    assert_eq!(
        (older_relay, older_arrival, newer_relay, departure),
        (
            FIRST_RELAY,
            connected(older_id, "alice"),
            SECOND_RELAY,
            (
                FIRST_RELAY,
                Presence::Disconnected {
                    client_id: older_id,
                    reason: DisconnectReason::DisconnectedByService,
                }
            )
        )
    );
}

#[tokio::test]
async fn a_lost_relay_is_reported_while_the_rest_of_the_group_keeps_working() {
    let (first, second) = (a_relay().build(), a_relay().build());
    let (mut game_server, mut events) = a_game_server_on(&[&first, &second]).await;
    let mut alice = first.player("alice").await;
    game_server
        .relay(FIRST_RELAY)
        .unwrap()
        .subscribe_client(id_of(&alice), A_TOPIC)
        .await
        .unwrap();

    second.stop().await;
    let lost = next_lost_relay(&mut events).await;
    let unreachable = game_server.relay(SECOND_RELAY).map(|_| ());
    let published = game_server.publish(A_TOPIC, A_PAYLOAD).await;
    let received = complete(alice.receive()).await.unwrap().payload.to_vec();
    let replacement = a_relay().build();
    let rejoined = game_server.attach(replacement.service().await);
    let connected = game_server.connected_relays();
    game_server.close().await.unwrap();
    first.close([alice]).await;
    replacement.close([]).await;

    assert!(published.is_ok());
    assert_eq!(
        (lost, unreachable, received.as_slice(), rejoined, connected),
        (
            SECOND_RELAY,
            Err(RelayNotConnected(SECOND_RELAY)),
            A_PAYLOAD,
            THIRD_RELAY,
            vec![FIRST_RELAY, THIRD_RELAY]
        )
    );
}

#[tokio::test]
async fn an_operation_refused_by_one_relay_names_that_relay() {
    let (first, second) = (a_relay().build(), a_relay().build());
    let (mut game_server, _events) = a_game_server_on(&[&first, &second]).await;
    game_server
        .relay(FIRST_RELAY)
        .unwrap()
        .create_topic(A_RUNTIME_TOPIC)
        .await
        .unwrap();

    let outcome = game_server.subscribe(A_RUNTIME_TOPIC).await;
    game_server.close().await.unwrap();
    first.close([]).await;
    second.close([]).await;

    assert!(matches!(
        outcome,
        Err(RelayGroupError::Failed(failures)) if matches!(
            failures.as_slice(),
            [RelayFailure {
                relay: SECOND_RELAY,
                error: RequestError::SubscriptionRejected(
                    SubscriptionRejection::TopicNotRegistered
                ),
            }]
        )
    ));
}

#[tokio::test]
async fn a_group_without_relays_refuses_to_publish_and_ends_when_closed() {
    let (mut game_server, mut events) = RelayGroup::open([]);

    let published = game_server.publish(A_TOPIC, A_PAYLOAD).await;
    let datagram = game_server.publish_unreliable(A_TOPIC, A_PAYLOAD).await;
    game_server.close().await.unwrap();
    let ended = complete(events.receive()).await.is_none();

    assert!(matches!(
        (published, datagram),
        (
            Err(RelayGroupError::NoRelayConnected),
            Err(RelayGroupError::NoRelayConnected)
        )
    ));
    assert!(ended);
}
