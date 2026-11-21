use crate::fixtures::tls_config::*;
use std::error::Error;
use transport::quic::tls::{TlsConfigError, client_config_from_pem, server_config_from_pem};

#[test]
fn a_matching_pem_identity_creates_a_server_config() {
    let identity = a_tls_identity().build();

    let configured = server_config_from_pem(&identity.certificate_chain, &identity.private_key);

    assert!(configured.is_ok());
}

#[test]
fn valid_pem_trust_roots_create_a_client_config() {
    let identity = a_tls_identity().build();

    let configured = client_config_from_pem(&identity.trusted_certificates);

    assert!(configured.is_ok());
}

#[test]
fn an_empty_server_certificate_chain_is_rejected() {
    let identity = a_tls_identity().build();

    let configured = server_config_from_pem(&[], &identity.private_key);

    assert!(matches!(
        configured,
        Err(TlsConfigError::EmptyCertificateChain)
    ));
}

#[test]
fn malformed_server_certificate_pem_and_der_are_rejected() {
    let identity = a_tls_identity().build();

    let results = invalid_certificates()
        .map(|certificates| server_config_from_pem(certificates, &identity.private_key));

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn a_valid_leaf_does_not_hide_invalid_der_later_in_the_chain() {
    let identity = a_tls_identity().build();
    let certificates = [
        identity.certificate_chain.as_slice(),
        invalid_certificate_der(),
    ]
    .concat();

    let configured = server_config_from_pem(&certificates, &identity.private_key);

    assert!(matches!(
        configured,
        Err(TlsConfigError::InvalidCertificateChain)
    ));
}

#[test]
fn a_missing_server_private_key_is_rejected() {
    let identity = a_tls_identity().build();

    let configured = server_config_from_pem(&identity.certificate_chain, &[]);

    assert!(matches!(configured, Err(TlsConfigError::MissingPrivateKey)));
}

#[test]
fn malformed_private_key_pem_and_der_are_rejected() {
    let identity = a_tls_identity().build();

    let results =
        invalid_private_keys().map(|key| server_config_from_pem(&identity.certificate_chain, key));

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn a_private_key_from_another_identity_is_rejected() {
    let identity = a_tls_identity().build();
    let other_identity = a_tls_identity().build();

    let configured =
        server_config_from_pem(&identity.certificate_chain, &other_identity.private_key);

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

    let configured = server_config_from_pem(&identity.certificate_chain, &keys);

    assert!(matches!(
        configured,
        Err(TlsConfigError::MultiplePrivateKeys)
    ));
}

#[test]
fn a_valid_key_does_not_hide_a_later_malformed_key() {
    let identity = a_tls_identity().build();
    let keys = [identity.private_key.as_slice(), malformed_private_key_pem()].concat();

    let configured = server_config_from_pem(&identity.certificate_chain, &keys);

    assert!(matches!(configured, Err(TlsConfigError::InvalidPrivateKey)));
}

#[test]
fn empty_trust_roots_are_rejected() {
    let configured = client_config_from_pem(&[]);

    assert!(matches!(configured, Err(TlsConfigError::EmptyTrustRoots)));
}

#[test]
fn malformed_trust_root_pem_and_der_are_rejected() {
    let results = invalid_certificates().map(client_config_from_pem);

    assert!(results.iter().all(Result::is_err));
}

#[test]
fn valid_trust_roots_do_not_hide_invalid_der_in_a_later_certificate() {
    let identity = a_tls_identity().build();
    let certificates = [
        identity.trusted_certificates.as_slice(),
        invalid_certificate_der(),
    ]
    .concat();

    let configured = client_config_from_pem(&certificates);

    assert!(matches!(configured, Err(TlsConfigError::InvalidTrustRoots)));
}

#[test]
fn private_key_parse_errors_do_not_expose_secret_input() {
    let identity = a_tls_identity().build();
    let private_key = a_private_key_with_an_invalid_secret_header();

    let error = server_config_from_pem(&identity.certificate_chain, &private_key).unwrap_err();
    let diagnostics = format!("{error:?}\n{error}");

    assert!(matches!(error, TlsConfigError::InvalidPrivateKey));
    assert!(!diagnostics.contains(PRIVATE_KEY_CANARY));
    assert!(!diagnostics.contains(&format!("{private_key:?}")));
    assert!(error.source().is_none());
}
