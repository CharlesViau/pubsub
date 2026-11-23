use crate::fixtures::*;
use authentication::{AuthenticationError, AuthenticationGateway, OidcAuthenticationGateway};

#[tokio::test]
async fn concurrent_rotated_keys_share_one_refresh() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(blocked_refresh_configuration(&issuer))
        .await
        .unwrap();
    issuer.rotate_signing_key().await;
    let token = issuer.token().with_rotated_signing_key().build();
    let gate = issuer.block_next_key_response().await;

    let mut first = gateway.authenticate(&token);
    gate.wait_for_request(&mut first).await;
    let mut second = gateway.authenticate(&token);
    let second_waited = poll_pending(&mut second).await;
    gate.release();
    let (first, second) = within_refresh_timeout(async { tokio::join!(first, second) }).await;

    assert_eq!(
        (
            second_waited,
            first.is_ok(),
            second.is_ok(),
            issuer.key_requests()
        ),
        (true, true, true, 2)
    );
}

#[tokio::test]
async fn a_fresh_cached_key_authenticates_while_refresh_is_blocked() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(blocked_refresh_configuration(&issuer))
        .await
        .unwrap();
    let known_token = issuer.token().build();
    issuer.rotate_signing_key().await;
    let rotated_token = issuer.token().with_rotated_signing_key().build();
    let gate = issuer.block_next_key_response().await;

    let mut refreshing = gateway.authenticate(&rotated_token);
    gate.wait_for_request(&mut refreshing).await;
    let known = within_refresh_timeout(gateway.authenticate(&known_token)).await;
    gate.release();
    let rotated = within_refresh_timeout(refreshing).await;

    assert_eq!(
        (known.is_ok(), rotated.is_ok(), issuer.key_requests()),
        (true, true, 2)
    );
}

#[tokio::test]
async fn cancelling_refresh_releases_waiters_and_preserves_the_cache_and_cooldown() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(blocked_refresh_configuration(&issuer))
        .await
        .unwrap();
    let known_token = issuer.token().build();
    issuer.rotate_signing_key().await;
    let rotated_token = issuer.token().with_rotated_signing_key().build();
    let gate = issuer.block_next_key_response().await;

    let mut refreshing = gateway.authenticate(&rotated_token);
    gate.wait_for_request(&mut refreshing).await;
    let mut waiting = gateway.authenticate(&rotated_token);
    let waiter_blocked = poll_pending(&mut waiting).await;
    drop(refreshing);
    let waiting = within_refresh_timeout(waiting).await;
    let known = within_refresh_timeout(gateway.authenticate(&known_token)).await;
    let retried = within_refresh_timeout(gateway.authenticate(&rotated_token)).await;
    gate.release();

    assert_eq!(
        (
            waiter_blocked,
            waiting,
            known.is_ok(),
            retried,
            issuer.key_requests()
        ),
        (
            true,
            Err(AuthenticationError::UnknownSigningKey),
            true,
            Err(AuthenticationError::UnknownSigningKey),
            2,
        )
    );
}
