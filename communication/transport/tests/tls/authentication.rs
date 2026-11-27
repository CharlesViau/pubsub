use crate::fixtures::a_payload;
use crate::fixtures::tls_config::*;
use transport::quic::tls::{
    TlsConfigError, client_config_with_identity_from_pem, peer_has_certificate,
    server_config_with_optional_client_auth_from_pem,
};

#[tokio::test]
async fn a_trusted_client_certificate_authenticates_the_peer_and_transfers_payloads() {
    let exchange = an_authenticated_tls_exchange().connect().await;
    let frame = a_payload();

    let received = exchange.transfer_payload(&frame).await;
    let identified = peer_has_certificate(exchange.server.as_ref().unwrap());
    exchange.close().await;

    assert_eq!((identified, received), (true, frame));
}

#[tokio::test]
async fn a_pinned_self_signed_client_identity_is_accepted() {
    let identity = a_tls_identity().build();

    let exchange = an_authenticated_tls_exchange()
        .with_trusted_clients(identity.trusted_certificates.clone())
        .with_client_identity(identity)
        .connect()
        .await;
    let identified = peer_has_certificate(exchange.server.as_ref().unwrap());
    exchange.close().await;

    assert!(identified);
}

#[tokio::test]
async fn an_anonymous_client_can_connect_without_an_authenticated_identity() {
    let exchange = an_authenticated_tls_exchange()
        .without_client_identity()
        .connect()
        .await;
    let frame = a_payload();

    let received = exchange.transfer_payload(&frame).await;
    let identified = peer_has_certificate(exchange.server.as_ref().unwrap());
    exchange.close().await;

    assert_eq!((identified, received), (false, frame));
}

#[tokio::test]
async fn an_untrusted_client_certificate_is_rejected() {
    let unrelated = a_tls_identity().with_certificate_chain().build();

    let exchange = an_authenticated_tls_exchange()
        .with_client_identity(unrelated)
        .connect()
        .await;
    let rejected = exchange.server.is_err();
    exchange.close().await;

    assert!(rejected);
}

#[tokio::test]
async fn an_expired_client_certificate_is_rejected_by_its_trusted_authority() {
    let identity = a_tls_identity()
        .with_certificate_chain()
        .with_expired_certificate()
        .build();

    let exchange = an_authenticated_tls_exchange()
        .with_trusted_clients(identity.trusted_certificates.clone())
        .with_client_identity(identity)
        .connect()
        .await;
    let rejected = exchange.server.is_err();
    exchange.close().await;

    assert!(rejected);
}

#[test]
fn client_authentication_requires_trust_roots() {
    let identity = a_tls_identity().build();

    let configured = server_config_with_optional_client_auth_from_pem(
        &identity.certificate_chain,
        &identity.private_key,
        &[],
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(configured, Err(TlsConfigError::EmptyTrustRoots)));
}

#[test]
fn malformed_client_trust_roots_are_rejected() {
    let identity = a_tls_identity().build();

    let results = invalid_certificate_pem_cases().map(|roots| {
        server_config_with_optional_client_auth_from_pem(
            &identity.certificate_chain,
            &identity.private_key,
            roots,
            EXPECTED_APPLICATION_PROTOCOL,
        )
    });

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn an_empty_client_certificate_chain_is_rejected() {
    let identity = a_tls_identity().build();

    let configured = client_config_with_identity_from_pem(
        &identity.trusted_certificates,
        &[],
        &identity.private_key,
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(
        configured,
        Err(TlsConfigError::EmptyCertificateChain)
    ));
}

#[test]
fn a_client_certificate_must_match_its_private_key() {
    let identity = a_tls_identity().build();
    let unrelated = a_tls_identity().build();

    let configured = client_config_with_identity_from_pem(
        &identity.trusted_certificates,
        &identity.certificate_chain,
        &unrelated.private_key,
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(
        configured,
        Err(TlsConfigError::InvalidIdentity(_))
    ));
}
