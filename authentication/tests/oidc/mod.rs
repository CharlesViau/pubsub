mod concurrent_refresh;
mod endpoints;
mod key_rotation;
mod provider_responses;

use crate::fixtures::*;
use authentication::{
    AuthenticationError, AuthenticationGateway, OidcAuthenticationGateway, OidcConfigurationError,
};
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn a_keycloak_access_token_establishes_identity_without_provider_roles() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let token = issuer
        .token()
        .with_claim("realm_access", serde_json::json!({"roles":["Service"]}))
        .build();

    let identity = gateway.authenticate(&token).await.unwrap();

    assert_eq!(
        (identity.issuer(), identity.subject()),
        (issuer.url(), A_SUBJECT)
    );
}

#[tokio::test]
async fn authentication_preserves_the_access_token_expiration() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let expiration = an_expiration_timestamp();
    let token = issuer.token().with_claim("exp", expiration).build();

    let identity = gateway.authenticate(&token).await.unwrap();

    assert_eq!(
        identity.expires_at(),
        SystemTime::UNIX_EPOCH + Duration::from_secs(expiration)
    );
}

#[tokio::test]
async fn expired_access_tokens_are_rejected() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();

    let result = gateway
        .authenticate(&issuer.token().expired().build())
        .await;

    assert_eq!(result, Err(AuthenticationError::ExpiredToken));
}

#[tokio::test]
async fn tokens_not_yet_valid_are_rejected() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();

    let result = gateway
        .authenticate(&issuer.token().not_yet_valid().build())
        .await;

    assert_eq!(result, Err(AuthenticationError::NotYetValid));
}

#[tokio::test]
async fn invalid_identity_audience_and_token_types_are_rejected() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();

    for (case, token) in invalid_access_tokens(issuer.url()) {
        let result = gateway.authenticate(&token).await;

        assert_eq!(result, Err(AuthenticationError::InvalidToken), "{case}");
    }
}

#[tokio::test]
async fn a_standard_explicitly_typed_access_token_is_accepted() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let token = issuer
        .token()
        .with_header_type("at+jwt")
        .without_claim("typ")
        .build();

    let result = gateway.authenticate(&token).await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn a_tampered_signature_is_rejected() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let mut token = issuer.token().build().into_bytes();
    let signature_start = token.iter().rposition(|byte| *byte == b'.').unwrap() + 1;
    token[signature_start] = if token[signature_start] == b'A' {
        b'B'
    } else {
        b'A'
    };

    let result = gateway
        .authenticate(std::str::from_utf8(&token).unwrap())
        .await;

    assert_eq!(result, Err(AuthenticationError::InvalidToken));
}

#[tokio::test]
async fn cached_keys_avoid_network_requests_during_repeated_authentication() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();
    let token = issuer.token().build();

    gateway.authenticate(&token).await.unwrap();
    gateway.authenticate(&token).await.unwrap();

    assert_eq!(issuer.key_requests(), 1);
}

#[tokio::test]
async fn repeated_unknown_keys_do_not_amplify_remote_requests() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();

    for key_id in ["unknown-one", "unknown-two", "unknown-three"] {
        let _ = gateway
            .authenticate(&issuer.token().with_key_id(key_id).build())
            .await;
    }

    assert_eq!(issuer.key_requests(), 2);
}

#[tokio::test]
async fn an_expired_cache_fails_closed_when_refresh_is_unavailable() {
    let issuer = TestIssuer::start().await;
    let mut config = configuration(&issuer);
    config.key_cache_ttl = CACHE_TTL;
    config.minimum_refresh_interval = REFRESH_INTERVAL;
    let gateway = OidcAuthenticationGateway::discover(config).await.unwrap();
    issuer.fail_requests();
    tokio::time::sleep(CACHE_TTL + REFRESH_INTERVAL).await;

    let result = gateway.authenticate(&issuer.token().build()).await;

    assert_eq!(result, Err(AuthenticationError::Unavailable));
}

#[tokio::test]
async fn oversized_tokens_are_rejected_before_key_lookup() {
    let issuer = TestIssuer::start().await;
    let config = configuration(&issuer);
    let token = "x".repeat(config.max_token_bytes + 1);
    let gateway = OidcAuthenticationGateway::discover(config).await.unwrap();

    let result = gateway.authenticate(&token).await;

    assert_eq!(result, Err(AuthenticationError::TokenTooLarge));
}

#[tokio::test]
async fn an_oversized_signed_token_with_an_unknown_key_does_not_refresh_signing_keys() {
    let issuer = TestIssuer::start().await;
    let config = configuration(&issuer);
    let token = an_oversized_token_with_an_unknown_key(issuer.url(), config.max_token_bytes);
    let gateway = OidcAuthenticationGateway::discover(config).await.unwrap();
    let initial_key_requests = issuer.key_requests();

    let result = gateway.authenticate(&token).await;

    assert_eq!(
        (result, issuer.key_requests()),
        (
            Err(AuthenticationError::TokenTooLarge),
            initial_key_requests
        )
    );
}

#[tokio::test]
async fn http_issuer_requires_explicit_local_development_permission() {
    let issuer = TestIssuer::start().await;
    let mut config = configuration(&issuer);
    config.allow_loopback_http = false;

    let result = OidcAuthenticationGateway::discover(config).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidEndpoint)
    ));
}

#[tokio::test]
async fn local_development_permission_does_not_allow_nonloopback_http() {
    let issuer = TestIssuer::start().await;
    let mut config = configuration(&issuer);
    config.issuer = issuer.issuer_with_nonloopback_http();

    let result = OidcAuthenticationGateway::discover(config).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidEndpoint)
    ));
}

#[tokio::test]
async fn an_unknown_signing_key_cannot_authenticate() {
    let issuer = TestIssuer::start().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();

    let result = gateway
        .authenticate(&issuer.token().with_key_id("unknown-signing-key").build())
        .await;

    assert_eq!(result, Err(AuthenticationError::UnknownSigningKey));
}

#[tokio::test]
async fn the_discovered_issuer_must_match_the_configured_authority() {
    let issuer = TestIssuer::start().await;
    issuer
        .change_discovery_issuer("https://another-issuer.example")
        .await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidDiscovery)
    ));
}

#[tokio::test]
async fn ambiguous_signing_key_identifiers_are_rejected() {
    let issuer = TestIssuer::start().await;
    let mut keys = signing_keys();
    let duplicate = keys["keys"][0].clone();
    keys["keys"].as_array_mut().unwrap().push(duplicate);
    issuer.set_keys(keys).await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidSigningKeys)
    ));
}

#[tokio::test]
async fn an_encryption_key_cannot_be_used_for_authentication() {
    let issuer = TestIssuer::start().await;
    let mut keys = signing_keys();
    keys["keys"][0]["use"] = "enc".into();
    issuer.set_keys(keys).await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidSigningKeys)
    ));
}

#[tokio::test]
async fn a_short_rsa_modulus_is_rejected() {
    let issuer = TestIssuer::start().await;
    let mut keys = signing_keys();
    keys["keys"][0]["n"] = "AQAB".into();
    issuer.set_keys(keys).await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::InvalidSigningKeys)
    ));
}
