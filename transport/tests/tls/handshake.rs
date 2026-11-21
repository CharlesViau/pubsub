use crate::fixtures::an_encoded_delivery;
use crate::fixtures::tls_config::*;

#[tokio::test]
async fn a_trusted_localhost_connection_negotiates_the_protocol_and_exchanges_a_frame() {
    let exchange = a_tls_exchange().connect().await;
    let frame = an_encoded_delivery();

    let received = exchange.transfer_frame(&frame).await;
    let protocol = exchange.negotiated_protocol();
    exchange.close().await;

    assert_eq!(received, frame);
    assert_eq!(protocol.as_deref(), Some(EXPECTED_APPLICATION_PROTOCOL));
}

#[tokio::test]
async fn a_certificate_chain_signed_by_a_trusted_authority_is_accepted() {
    let identity = a_tls_identity().with_certificate_chain().build();

    let exchange = a_tls_exchange().with_identity(identity).connect().await;
    let connected = exchange.client.is_ok() && exchange.server.is_ok();
    exchange.close().await;

    assert!(connected);
}

#[tokio::test]
async fn a_trusted_authority_after_an_unrelated_root_is_used() {
    let identity = a_tls_identity().with_certificate_chain().build();
    let unrelated = a_tls_identity().with_certificate_chain().build();
    let roots = [
        unrelated.trusted_certificates,
        identity.trusted_certificates.clone(),
    ]
    .concat();

    let exchange = a_tls_exchange()
        .with_identity(identity)
        .with_trust_roots(roots)
        .connect()
        .await;
    let connected = exchange.client.is_ok() && exchange.server.is_ok();
    exchange.close().await;

    assert!(connected);
}

#[tokio::test]
async fn an_untrusted_server_certificate_is_rejected() {
    let unrelated = a_tls_identity().build();

    let exchange = a_tls_exchange()
        .with_trust_roots(unrelated.trusted_certificates)
        .connect()
        .await;
    let rejected = exchange.client.is_err();
    exchange.close().await;

    assert!(rejected);
}

#[tokio::test]
async fn a_certificate_for_another_hostname_is_rejected() {
    let exchange = a_tls_exchange()
        .with_server_name(UNMATCHED_SERVER_NAME)
        .connect()
        .await;
    let rejected = exchange.client.is_err();
    exchange.close().await;

    assert!(rejected);
}

#[tokio::test]
async fn an_expired_certificate_from_a_trusted_authority_is_rejected() {
    let identity = a_tls_identity()
        .with_certificate_chain()
        .with_expired_certificate()
        .build();

    let exchange = a_tls_exchange().with_identity(identity).connect().await;
    let rejected = exchange.client.is_err();
    exchange.close().await;

    assert!(rejected);
}

#[tokio::test]
async fn a_client_offering_another_application_protocol_is_rejected() {
    let exchange = a_tls_exchange()
        .with_other_client_protocol()
        .connect()
        .await;
    let rejected_by_client = exchange.client.is_err();
    let rejected_by_server = exchange.server.is_err();
    exchange.close().await;

    assert!(rejected_by_client);
    assert!(rejected_by_server);
}

#[tokio::test]
async fn a_client_without_an_application_protocol_is_rejected() {
    let exchange = a_tls_exchange().without_client_protocol().connect().await;
    let rejected_by_client = exchange.client.is_err();
    let rejected_by_server = exchange.server.is_err();
    exchange.close().await;

    assert!(rejected_by_client);
    assert!(rejected_by_server);
}
