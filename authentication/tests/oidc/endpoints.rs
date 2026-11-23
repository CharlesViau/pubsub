use crate::fixtures::{A_SUBJECT, TestIssuer, configuration};
use authentication::{AuthenticationGateway, OidcAuthenticationGateway, OidcConfigurationError};

#[tokio::test]
async fn a_discovered_jwks_query_is_preserved_when_authenticating_a_signed_token() {
    let issuer = TestIssuer::start().await;
    issuer.require_key_query().await;

    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let identity = gateway.authenticate(&issuer.token().build()).await.unwrap();

    assert_eq!(identity.subject(), A_SUBJECT);
}

#[tokio::test]
async fn an_issuer_url_with_a_query_is_rejected() {
    let issuer = TestIssuer::start().await;
    let mut config = configuration(&issuer);
    config.issuer = issuer.issuer_with_query();

    let result = OidcAuthenticationGateway::discover(config).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidEndpoint)
    ));
}

#[tokio::test]
async fn discovered_jwks_userinfo_is_rejected() {
    let issuer = TestIssuer::start().await;
    issuer
        .change_keys_uri(issuer.keys_uri_with_userinfo())
        .await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidEndpoint)
    ));
}

#[tokio::test]
async fn a_discovered_jwks_fragment_is_rejected() {
    let issuer = TestIssuer::start().await;
    issuer
        .change_keys_uri(issuer.keys_uri_with_fragment())
        .await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidEndpoint)
    ));
}

#[tokio::test]
async fn loopback_development_permission_does_not_allow_nonloopback_jwks_http() {
    let issuer = TestIssuer::start().await;
    issuer
        .change_keys_uri(issuer.keys_uri_with_nonloopback_http())
        .await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidEndpoint)
    ));
}
