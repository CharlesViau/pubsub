use crate::fixtures::{A_SUBJECT, ROTATED_KEY_ID, TestIssuer, configuration};
use authentication::{AuthenticationError, AuthenticationGateway, OidcAuthenticationGateway};

#[tokio::test]
async fn a_rotated_signing_key_authenticates_after_refreshing_the_cached_key_set() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    issuer.rotate_signing_key().await;
    let token = issuer.token().with_rotated_signing_key().build();

    let identity = gateway.authenticate(&token).await;

    assert_eq!(
        identity.map(|identity| identity.subject().to_owned()),
        Ok(A_SUBJECT.to_owned())
    );
}

#[tokio::test]
async fn an_old_signer_cannot_authenticate_by_claiming_the_rotated_key_identifier() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    issuer.rotate_signing_key().await;
    let token = issuer.token().with_key_id(ROTATED_KEY_ID).build();

    let result = gateway.authenticate(&token).await;

    assert_eq!(result, Err(AuthenticationError::InvalidToken));
}

#[tokio::test]
async fn a_removed_signing_key_is_rejected_after_refresh() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let original_token = issuer.token().build();
    gateway.authenticate(&original_token).await.unwrap();
    issuer.rotate_signing_key().await;
    gateway
        .authenticate(&issuer.token().with_rotated_signing_key().build())
        .await
        .unwrap();

    let result = gateway.authenticate(&original_token).await;

    assert_eq!(result, Err(AuthenticationError::UnknownSigningKey));
}
