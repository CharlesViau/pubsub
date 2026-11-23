use super::fixtures::*;
use clap::error::ErrorKind;

#[test]
fn oidc_authentication_is_disabled_without_an_issuer() {
    let options = server_arguments().parse().unwrap();

    assert!(options.oidc.is_none());
}

#[test]
fn an_oidc_issuer_requires_an_audience() {
    let parsed = server_arguments()
        .with_option("--oidc-issuer", OIDC_ISSUER)
        .parse();

    assert!(matches!(parsed, Err(error) if error.kind() == ErrorKind::MissingRequiredArgument));
}

#[test]
fn an_oidc_audience_requires_an_issuer() {
    let parsed = server_arguments()
        .with_option("--oidc-audience", OIDC_AUDIENCE)
        .parse();

    assert!(matches!(parsed, Err(error) if error.kind() == ErrorKind::MissingRequiredArgument));
}

#[test]
fn oidc_settings_preserve_the_configured_issuer_and_audience() {
    let options = server_arguments()
        .with_option("--oidc-issuer", OIDC_ISSUER)
        .with_option("--oidc-audience", OIDC_AUDIENCE)
        .parse()
        .unwrap();

    let configured = options.oidc.unwrap();

    assert_eq!(
        (configured.issuer, configured.audience),
        (OIDC_ISSUER.into(), OIDC_AUDIENCE.into())
    );
}

#[test]
fn loopback_http_requires_an_explicit_development_option() {
    let options = server_arguments()
        .with_option("--oidc-issuer", OIDC_ISSUER)
        .with_option("--oidc-audience", OIDC_AUDIENCE)
        .parse()
        .unwrap();

    assert!(!options.oidc.unwrap().allow_loopback_http);
}

#[test]
fn loopback_http_can_be_enabled_for_local_identity_providers() {
    let options = server_arguments()
        .with_option("--oidc-issuer", LOOPBACK_OIDC_ISSUER)
        .with_option("--oidc-audience", OIDC_AUDIENCE)
        .with_flag("--oidc-allow-loopback-http")
        .parse()
        .unwrap();

    assert!(options.oidc.unwrap().allow_loopback_http);
}

#[test]
fn the_development_http_option_requires_an_issuer() {
    let parsed = server_arguments()
        .with_flag("--oidc-allow-loopback-http")
        .parse();

    assert!(matches!(parsed, Err(error) if error.kind() == ErrorKind::MissingRequiredArgument));
}

#[test]
fn service_authentication_is_disabled_without_a_trusted_certificate_file() {
    let options = server_arguments().parse().unwrap();

    assert!(options.service_ca.is_none());
}

#[test]
fn a_service_certificate_authority_can_be_configured() {
    let options = server_arguments()
        .with_option("--service-ca", SERVICE_CA_FILE)
        .parse()
        .unwrap();

    assert_eq!(options.service_ca, Some(SERVICE_CA_FILE.into()));
}

#[test]
fn a_frame_limit_too_small_for_a_request_is_rejected() {
    let result = server_arguments()
        .with_option("--max-frame-bytes", "1")
        .parse();

    assert!(matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation));
}

#[test]
fn a_command_capacity_above_the_channel_limit_is_rejected() {
    let excessive_capacity = tokio::sync::Semaphore::MAX_PERMITS + 1;

    let result = server_arguments()
        .with_option("--command-capacity", &excessive_capacity.to_string())
        .parse();

    assert!(matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation));
}

#[test]
fn valid_arguments_register_each_requested_topic() {
    let options = server_arguments()
        .with_option("--topic", ANOTHER_TOPIC)
        .parse()
        .unwrap();

    let registered: Vec<_> = options
        .server
        .topics
        .iter()
        .map(|topic| topic.topic_id.0)
        .collect();

    assert_eq!(
        registered,
        [
            A_TOPIC.parse::<u32>().unwrap(),
            ANOTHER_TOPIC.parse().unwrap()
        ]
    );
}

#[test]
fn custom_limits_reach_their_corresponding_server_settings() {
    let mut arguments = server_arguments()
        .with_option("--workers", &CUSTOM_WORKERS.to_string())
        .with_option("--shutdown-timeout-secs", &CUSTOM_SHUTDOWN_SECS.to_string());
    for (name, limit) in CUSTOM_LIMITS {
        arguments = arguments.with_option(name, &limit.to_string());
    }

    let options = arguments.parse().unwrap();
    let capacities = [
        options.server.command_capacity.get(),
        options.server.client_mailbox_capacity.get(),
        options.server.max_connections.get(),
        options.server.encoded_delivery_capacity.get(),
        options.server.message_limits.max_message_bytes(),
        options.server.topics[0].max_pending_messages.get(),
        options.server.delivery_batch_size.get(),
        options.server.connection_limits.receive_window_bytes.get(),
        options.server.connection_limits.send_window_bytes.get(),
        options
            .server
            .connection_limits
            .datagram_receive_buffer_bytes
            .get(),
    ];

    assert_eq!(capacities, CUSTOM_LIMITS.map(|(_, limit)| limit));
    assert_eq!(options.worker_threads.unwrap().get(), CUSTOM_WORKERS);
    assert_eq!(options.shutdown_timeout.as_secs(), CUSTOM_SHUTDOWN_SECS);
}

#[test]
fn custom_progress_deadlines_reach_the_service_configuration() {
    let arguments = server_arguments()
        .with_option(
            "--first-request-timeout-secs",
            &CUSTOM_FIRST_REQUEST_SECS.to_string(),
        )
        .with_option(
            "--frame-completion-timeout-secs",
            &CUSTOM_FRAME_COMPLETION_SECS.to_string(),
        );

    let options = arguments.parse().unwrap();
    let deadlines = [
        options.server.request_timeouts.first_request.as_secs(),
        options.server.request_timeouts.frame_completion.as_secs(),
    ];

    assert_eq!(
        deadlines,
        [CUSTOM_FIRST_REQUEST_SECS, CUSTOM_FRAME_COMPLETION_SECS]
    );
}

#[test]
fn resource_windows_must_fit_the_protocol_frame_budget() {
    let results = ["--receive-window-bytes", "--send-window-bytes"]
        .map(|option| server_arguments().with_option(option, "1").parse());

    assert!(
        results.iter().all(
            |result| matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation)
        )
    );
}

#[test]
fn deadlines_must_fit_the_monotonic_clock() {
    let results = [
        "--shutdown-timeout-secs",
        "--first-request-timeout-secs",
        "--frame-completion-timeout-secs",
    ]
    .map(|option| {
        server_arguments()
            .with_option(option, &u64::MAX.to_string())
            .parse()
    });

    assert!(
        results.iter().all(
            |result| matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation)
        )
    );
}

#[test]
fn duplicate_topics_are_rejected() {
    let result = server_arguments().with_option("--topic", A_TOPIC).parse();

    assert!(matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation));
}

#[test]
fn a_tls_identity_is_required() {
    for required in ["--cert", "--key"] {
        let result = server_arguments().without_option(required).parse();

        assert!(matches!(result, Err(error) if error.kind() == ErrorKind::MissingRequiredArgument));
    }
}

#[test]
fn startup_topics_are_optional_because_services_create_topics_at_runtime() {
    let options = server_arguments()
        .without_option("--topic")
        .parse()
        .unwrap();

    assert!(options.server.topics.is_empty());
}

#[test]
fn zero_limits_are_rejected() {
    let results = [
        "--workers",
        "--command-capacity",
        "--mailbox-capacity",
        "--topic-capacity",
        "--max-connections",
        "--delivery-cache-capacity",
        "--max-frame-bytes",
        "--shutdown-timeout-secs",
        "--delivery-batch-size",
        "--receive-window-bytes",
        "--send-window-bytes",
        "--first-request-timeout-secs",
        "--datagram-receive-buffer-bytes",
        "--frame-completion-timeout-secs",
    ]
    .map(|limit| server_arguments().with_option(limit, "0").parse());

    assert!(
        results.iter().all(
            |result| matches!(result, Err(error) if error.kind() == ErrorKind::ValueValidation)
        )
    );
}

#[test]
fn invalid_topic_ids_are_rejected() {
    for topic in ["-1", "4294967296", "position"] {
        let result = server_arguments()
            .without_option("--topic")
            .with_option("--topic", topic)
            .parse();

        assert!(result.is_err());
    }
}

#[test]
fn an_invalid_listening_address_is_rejected() {
    let result = server_arguments()
        .without_option("--bind")
        .with_option("--bind", "not-an-address")
        .parse();

    assert!(result.is_err());
}
