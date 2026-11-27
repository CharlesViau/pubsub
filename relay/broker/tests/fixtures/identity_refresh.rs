use super::client_connection::RecordingConnection;
use super::game_broker::{PLAYER, a_game_broker, connect_player_recording_its_connection};
use authentication::AuthenticatedIdentity;
use broker::Broker;
use std::sync::Arc;
use std::time::Duration;

pub fn a_refreshable_broker() -> (Broker, Arc<RecordingConnection>) {
    let mut broker = a_game_broker();
    let connection = connect_player_recording_its_connection(&mut broker, PLAYER);
    (broker, connection)
}

pub fn renewed_identity(broker: &Broker) -> AuthenticatedIdentity {
    let identity = broker.authenticated_identity(PLAYER).unwrap();
    AuthenticatedIdentity::new(
        identity.issuer().to_owned(),
        identity.subject().to_owned(),
        identity.expires_at() + Duration::from_secs(600),
    )
    .unwrap()
}

pub fn identities_for_different_accounts(broker: &Broker) -> [AuthenticatedIdentity; 2] {
    let identity = renewed_identity(broker);
    [
        AuthenticatedIdentity::new(
            "another-issuer",
            identity.subject().to_owned(),
            identity.expires_at(),
        )
        .unwrap(),
        AuthenticatedIdentity::new(
            identity.issuer().to_owned(),
            "another-subject",
            identity.expires_at(),
        )
        .unwrap(),
    ]
}
