use crate::fixtures::{A_SUBJECT, TestIssuer, configuration};
use authentication::{AuthenticationGateway, OidcAuthenticationGateway, OidcConfigurationError};

#[tokio::test]
async fn an_oversized_key_document_is_rejected_from_its_content_length() {
    let issuer = TestIssuer::start().await;
    issuer.exceed_key_document_limit().await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::ProviderUnavailable)
    ));
}

#[tokio::test]
async fn an_oversized_chunked_key_document_is_rejected_without_a_content_length() {
    let issuer = TestIssuer::start().await;
    issuer.exceed_key_document_limit().await;
    issuer.send_chunked_keys().await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        result,
        Err(OidcConfigurationError::ProviderUnavailable)
    ));
}

#[tokio::test]
async fn a_bounded_chunked_key_document_can_authenticate_a_signed_token() {
    let issuer = TestIssuer::start().await;
    issuer.send_chunked_keys().await;
    let gateway = OidcAuthenticationGateway::discover(configuration(&issuer))
        .await
        .unwrap();

    let result = gateway.authenticate(&issuer.token().build()).await;

    assert_eq!(
        result.map(|identity| identity.subject().to_owned()),
        Ok(A_SUBJECT.to_owned())
    );
}

#[tokio::test]
async fn a_key_document_redirect_is_rejected_without_contacting_its_target() {
    let issuer = TestIssuer::start().await;
    let redirect_target = TestIssuer::start().await;
    issuer.redirect_key_requests_to(&redirect_target).await;

    let result = OidcAuthenticationGateway::discover(configuration(&issuer)).await;

    assert!(matches!(
        (result, redirect_target.key_requests()),
        (Err(OidcConfigurationError::ProviderUnavailable), 0)
    ));
}
