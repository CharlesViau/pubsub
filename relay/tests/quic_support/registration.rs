#[path = "../fixtures/quic_registration.rs"]
mod fixtures;

#[path = "../fixtures/quic_expiration.rs"]
mod expiration;

use crate::quic::ClientError;
use crate::quic::support_tests::fixtures::a_client_id;
use broker::ClientNotConnected;
use communication::quic::ConnectionError;
use expiration::{ExpiredDelivery, expire_a_reserved_delivery};
use fixtures::*;

#[tokio::test]
async fn expiration_while_waiting_for_command_capacity_preserves_its_close_reason() {
    let outcome = expire_registration_with_a_full_command_queue().await;

    assert!(outcome.waited_for_capacity);
    assert!(matches!(outcome.error, ClientError::AuthenticationExpired));
    assert!(matches!(
        outcome.peer_closed,
        ConnectionError::ApplicationClosed(reason)
            if reason.error_code == protocol::AUTHENTICATION_EXPIRED_CODE.into()
    ));
    assert!(matches!(outcome.remaining_client, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[tokio::test]
async fn expiration_with_a_reserved_delivery_preserves_its_close_reason() {
    let outcome = expire_a_reserved_delivery().await;

    assert!(
        matches!(
            &outcome,
            ExpiredDelivery {
                batch_was_pending: true,
                error: ClientError::AuthenticationExpired,
                peer_closed: ConnectionError::ApplicationClosed(reason),
            } if reason.error_code == protocol::AUTHENTICATION_EXPIRED_CODE.into()
        ),
        "{outcome:?}"
    );
}
