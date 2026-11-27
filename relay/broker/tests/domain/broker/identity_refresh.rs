use crate::fixtures::game_broker::{PLAYER, PRESENCE, SERVICE};
use crate::fixtures::identity_refresh::{
    a_refreshable_broker, identities_for_different_accounts, renewed_identity,
};
use broker::commands::RefreshClientIdentity;
use broker::{BrokerCommand, IdentityRefreshError};

#[test]
fn refreshing_a_registered_identity_replaces_its_expiration() {
    let (mut broker, _) = a_refreshable_broker();
    let renewed = renewed_identity(&broker);

    let result = RefreshClientIdentity {
        client_id: PLAYER,
        identity: renewed.clone(),
    }
    .execute(&mut broker);

    assert_eq!(
        (result, broker.authenticated_identity(PLAYER)),
        (Ok(()), Some(&renewed))
    );
}

#[test]
fn refreshing_a_disconnected_player_does_not_register_it_again() {
    let (mut broker, _) = a_refreshable_broker();
    let renewed = renewed_identity(&broker);
    broker.disconnect(PLAYER);

    let result = broker.refresh_client_identity(PLAYER, renewed);

    assert_eq!(
        (result, broker.authenticated_identity(PLAYER)),
        (Err(IdentityRefreshError::ClientNotConnected(PLAYER)), None)
    );
}

#[test]
fn refreshing_a_player_closed_by_its_peer_preserves_its_old_identity() {
    let (mut broker, connection) = a_refreshable_broker();
    let previous = broker.authenticated_identity(PLAYER).cloned();
    let renewed = renewed_identity(&broker);
    connection.close_from_peer();

    let result = broker.refresh_client_identity(PLAYER, renewed);

    assert_eq!(
        (result, broker.authenticated_identity(PLAYER)),
        (
            Err(IdentityRefreshError::ClientNotConnected(PLAYER)),
            previous.as_ref()
        )
    );
}

#[test]
fn refreshing_cannot_replace_the_issuer_or_subject() {
    let (mut broker, _) = a_refreshable_broker();
    let previous = broker.authenticated_identity(PLAYER).cloned();

    let results = identities_for_different_accounts(&broker)
        .map(|identity| broker.refresh_client_identity(PLAYER, identity));

    assert_eq!(
        (results, broker.authenticated_identity(PLAYER)),
        (
            [Err(IdentityRefreshError::IdentityMismatch(PLAYER)); 2],
            previous.as_ref()
        )
    );
}

#[test]
fn refreshing_cannot_assign_a_player_identity_to_a_service() {
    let (mut broker, _) = a_refreshable_broker();
    let renewed = renewed_identity(&broker);

    let result = broker.refresh_client_identity(SERVICE, renewed);

    assert_eq!(
        (result, broker.authenticated_identity(SERVICE)),
        (Err(IdentityRefreshError::IdentityMismatch(SERVICE)), None)
    );
}

#[test]
fn refreshing_does_not_announce_a_second_connection() {
    let (mut broker, _) = a_refreshable_broker();
    broker.request_subscribe(SERVICE, PRESENCE).unwrap();
    broker
        .take_next_message_for_client(SERVICE)
        .unwrap()
        .unwrap();
    let renewed = renewed_identity(&broker);

    broker.refresh_client_identity(PLAYER, renewed).unwrap();
    let repeated_presence = broker.take_next_message_for_client(SERVICE).unwrap();

    assert!(repeated_presence.is_none());
}
