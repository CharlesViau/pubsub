use crate::quic::ConfigureServerError;
use crate::tests::fixtures::config::{a_config, a_tls_config, invalid_configurations};
use std::sync::Arc;

#[test]
fn a_valid_configuration_prepares_exclusively_owned_tls_settings() {
    let config = a_config();

    let configured = config.apply_to(a_tls_config());

    assert!(configured.is_ok());
}

#[test]
fn unsupported_frame_window_and_deadline_budgets_are_rejected() {
    for (config, expected) in invalid_configurations() {
        let result = config.validate();

        assert_eq!(result, Err(expected));
    }
}

#[test]
fn shared_transport_settings_cannot_be_reconfigured() {
    let tls = a_tls_config();
    let shared = Arc::clone(&tls.transport);

    let result = a_config().apply_to(tls).err();
    drop(shared);

    assert_eq!(
        result,
        Some(ConfigureServerError::SharedTransportConfiguration)
    );
}
