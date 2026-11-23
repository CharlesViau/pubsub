use crate::fixtures::tls_config::*;
use std::error::Error;
use transport::quic::tls::{TlsConfigError, client_config_from_pem, server_config_from_pem};

#[test]
fn an_empty_server_certificate_chain_is_rejected() {
    let identity = a_tls_identity().build();

    let configured =
        server_config_from_pem(&[], &identity.private_key, EXPECTED_APPLICATION_PROTOCOL);

    assert!(matches!(
        configured,
        Err(TlsConfigError::EmptyCertificateChain)
    ));
}

#[test]
fn malformed_server_certificate_pem_and_der_are_rejected() {
    let identity = a_tls_identity().build();

    let results = invalid_certificate_pem_cases().map(|certificates| {
        server_config_from_pem(
            certificates,
            &identity.private_key,
            EXPECTED_APPLICATION_PROTOCOL,
        )
    });

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn a_valid_leaf_does_not_hide_invalid_der_later_in_the_chain() {
    let identity = a_tls_identity().build();
    let certificates = [
        identity.certificate_chain.as_slice(),
        a_pem_certificate_with_invalid_der(),
    ]
    .concat();

    let configured = server_config_from_pem(
        &certificates,
        &identity.private_key,
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(
        configured,
        Err(TlsConfigError::InvalidCertificateChain)
    ));
}

#[test]
fn a_missing_server_private_key_is_rejected() {
    let identity = a_tls_identity().build();

    let configured = server_config_from_pem(
        &identity.certificate_chain,
        &[],
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(configured, Err(TlsConfigError::MissingPrivateKey)));
}

#[test]
fn malformed_private_key_pem_and_der_are_rejected() {
    let identity = a_tls_identity().build();

    let results = invalid_private_key_pem_cases().map(|key| {
        server_config_from_pem(
            &identity.certificate_chain,
            key,
            EXPECTED_APPLICATION_PROTOCOL,
        )
    });

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn a_private_key_from_another_identity_is_rejected() {
    let identity = a_tls_identity().build();
    let other_identity = a_tls_identity().build();

    let configured = server_config_from_pem(
        &identity.certificate_chain,
        &other_identity.private_key,
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(
        configured,
        Err(TlsConfigError::InvalidIdentity(_))
    ));
}

#[test]
fn duplicate_private_keys_are_rejected() {
    let identity = a_tls_identity().build();
    let keys = [
        identity.private_key.as_slice(),
        identity.private_key.as_slice(),
    ]
    .concat();

    let configured = server_config_from_pem(
        &identity.certificate_chain,
        &keys,
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(
        configured,
        Err(TlsConfigError::MultiplePrivateKeys)
    ));
}

#[test]
fn a_valid_key_does_not_hide_a_later_malformed_key() {
    let identity = a_tls_identity().build();
    let keys = [identity.private_key.as_slice(), malformed_private_key_pem()].concat();

    let configured = server_config_from_pem(
        &identity.certificate_chain,
        &keys,
        EXPECTED_APPLICATION_PROTOCOL,
    );

    assert!(matches!(configured, Err(TlsConfigError::InvalidPrivateKey)));
}

#[test]
fn empty_trust_roots_are_rejected() {
    let configured = client_config_from_pem(&[], EXPECTED_APPLICATION_PROTOCOL);

    assert!(matches!(configured, Err(TlsConfigError::EmptyTrustRoots)));
}

#[test]
fn malformed_trust_root_pem_and_der_are_rejected() {
    let results = invalid_certificate_pem_cases()
        .map(|certificates| client_config_from_pem(certificates, EXPECTED_APPLICATION_PROTOCOL));

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn valid_trust_roots_do_not_hide_invalid_der_in_a_later_certificate() {
    let identity = a_tls_identity().build();
    let certificates = [
        identity.trusted_certificates.as_slice(),
        a_pem_certificate_with_invalid_der(),
    ]
    .concat();

    let configured = client_config_from_pem(&certificates, EXPECTED_APPLICATION_PROTOCOL);

    assert!(matches!(configured, Err(TlsConfigError::InvalidTrustRoots)));
}

#[test]
fn private_key_parse_errors_do_not_expose_secret_input() {
    let identity = a_tls_identity().build();
    let private_key = a_private_key_with_an_invalid_secret_header();

    let error = server_config_from_pem(
        &identity.certificate_chain,
        &private_key,
        EXPECTED_APPLICATION_PROTOCOL,
    )
    .unwrap_err();
    let diagnostics = format!("{error:?}\n{error}");

    assert!(matches!(error, TlsConfigError::InvalidPrivateKey));
    assert!(!diagnostics.contains(PRIVATE_KEY_CANARY));
    assert!(!diagnostics.contains(&format!("{private_key:?}")));
    assert!(error.source().is_none());
}
