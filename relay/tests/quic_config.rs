#[path = "fixtures/quic_config.rs"]
mod fixtures;

use crate::{QuicServer, QuicServerConfigError, QuicServerError};
use communication::quic::{ConnectionLimitsError, ServerCommunicationConfigError};
use fixtures::*;
use std::net::UdpSocket;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn the_default_connection_budget_accepts_a_valid_service_configuration() {
    let config = a_config();

    let result = config.validate();

    assert!(result.is_ok());
}

#[test]
fn the_largest_supported_command_capacity_is_accepted_without_starting_a_broker() {
    let mut config = a_config();
    config.command_capacity = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS).unwrap();

    let result = config.validate();

    assert!(result.is_ok());
}

#[test]
fn a_command_capacity_above_the_channel_limit_is_rejected() {
    let mut config = a_config();
    config.command_capacity = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1).unwrap();

    let result = config.validate();

    assert_eq!(
        result,
        Err(QuicServerConfigError::CommandCapacityTooLarge {
            configured: config.command_capacity.get(),
            maximum: tokio::sync::Semaphore::MAX_PERMITS,
        })
    );
}

#[test]
fn duplicate_topics_are_rejected() {
    let mut config = a_config();
    config.topics.push(a_topic());

    let result = config.validate();

    assert!(
        matches!(result, Err(QuicServerConfigError::DuplicateTopic(id)) if id == a_topic().topic_id)
    );
}

#[test]
fn a_pending_connection_capacity_above_the_semaphore_limit_is_rejected() {
    let mut config = a_config();
    config.max_connections = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1).unwrap();

    let result = config.validate();

    assert_eq!(
        result,
        Err(QuicServerConfigError::PendingConnectionCapacityTooLarge {
            configured: config.max_connections.get(),
            maximum: tokio::sync::Semaphore::MAX_PERMITS,
        })
    );
}

#[test]
fn a_larger_connection_budget_with_a_supported_pending_cap_is_accepted() {
    let mut config = a_config();
    config.max_connections = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1).unwrap();
    config.limits.max_pending_connections = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS);

    let result = config.validate();

    assert_eq!(result, Ok(()));
}

#[test]
fn the_total_connection_budget_caps_pending_connections() {
    let mut config = a_config();
    config.limits.max_pending_connections = NonZeroUsize::new(usize::MAX);

    let result = config.validate();

    assert_eq!(result, Ok(()));
}

#[test]
fn the_message_budget_must_fit_a_permission_request_with_maximum_identifiers() {
    let mut config = a_config();
    config.message_limits = message_limits(minimum_frame_length() - 1);

    let result = config.validate();

    assert!(matches!(
        communication_refusal(result),
        Some(ServerCommunicationConfigError::FrameLimitTooSmall { .. })
    ));
}

#[test]
fn the_smallest_accepted_budget_encodes_a_permission_request() {
    let mut config = a_config();
    config.message_limits = message_limits(minimum_frame_length());
    config.validate().unwrap();

    let result = codec_for(config.message_limits)
        .encode_into(a_maximum_permission_request(), &mut Vec::new());

    assert!(result.is_ok());
}

#[test]
fn the_smallest_accepted_budget_encodes_targeted_subscription_requests() {
    let mut config = a_config();
    config.message_limits = message_limits(minimum_frame_length());
    config.validate().unwrap();

    let results = maximum_client_subscription_requests()
        .map(|frame| codec_for(config.message_limits).encode_into(frame, &mut Vec::new()));

    assert!(results.into_iter().all(|result| result.is_ok()));
}

#[test]
fn the_receive_window_must_fit_the_configured_frame_budget() {
    let mut config = a_config();
    config.connection_limits.receive_window_bytes =
        NonZeroUsize::new(config.message_limits.max_message_bytes() - 1).unwrap();

    let result = config.validate();

    assert!(matches!(
        connection_limits_refusal(result),
        Some(ConnectionLimitsError::ReceiveWindowTooSmall { .. })
    ));
}

#[test]
fn the_send_window_must_fit_the_configured_frame_budget() {
    let mut config = a_config();
    config.connection_limits.send_window_bytes =
        NonZeroUsize::new(config.message_limits.max_message_bytes() - 1).unwrap();

    let result = config.validate();

    assert!(matches!(
        connection_limits_refusal(result),
        Some(ConnectionLimitsError::SendWindowTooSmall { .. })
    ));
}

#[test]
fn a_zero_first_request_deadline_is_rejected() {
    let mut config = a_config();
    config.request_timeouts.first_request = Duration::ZERO;

    let result = config.validate();

    assert!(matches!(
        communication_refusal(result),
        Some(ServerCommunicationConfigError::InvalidFirstRequestTimeout)
    ));
}

#[test]
fn a_zero_frame_completion_deadline_is_rejected() {
    let mut config = a_config();
    config.request_timeouts.frame_completion = Duration::ZERO;

    let result = config.validate();

    assert!(matches!(
        communication_refusal(result),
        Some(ServerCommunicationConfigError::InvalidFrameCompletionTimeout)
    ));
}

#[test]
fn an_unrepresentable_deadline_is_rejected() {
    let mut config = a_config();
    config.request_timeouts.frame_completion = Duration::MAX;

    let result = config.validate();

    assert!(matches!(
        communication_refusal(result),
        Some(ServerCommunicationConfigError::InvalidFrameCompletionTimeout)
    ));
}

#[test]
fn invalid_configuration_is_rejected_before_binding_an_occupied_address() {
    let socket = UdpSocket::bind(loopback_address()).unwrap();
    let mut config = a_config();
    config.topics.push(a_topic());

    let result = QuicServer::bind(socket.local_addr().unwrap(), a_tls_config(), config);
    drop(socket);

    assert!(matches!(
        result,
        Err(QuicServerError::Configuration(
            QuicServerConfigError::DuplicateTopic(_)
        ))
    ));
}

#[test]
fn shared_transport_settings_are_rejected_before_binding() {
    let tls = a_tls_config();
    let shared = Arc::clone(&tls.transport);

    let result = QuicServer::bind(loopback_address(), tls, a_config());
    drop(shared);

    assert!(matches!(
        result,
        Err(QuicServerError::SharedTransportConfiguration)
    ));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn a_receive_window_larger_than_quic_can_represent_is_rejected() {
    let mut config = a_config();
    config.connection_limits.receive_window_bytes = NonZeroUsize::new(usize::MAX).unwrap();

    let result = config.validate();

    assert!(matches!(
        connection_limits_refusal(result),
        Some(ConnectionLimitsError::ReceiveWindowTooLarge(_))
    ));
}

#[tokio::test]
async fn a_weak_transport_observer_does_not_prevent_binding() {
    let tls = a_tls_config();
    let observer = Arc::downgrade(&tls.transport);

    let result = match QuicServer::bind(loopback_address(), tls, a_config()) {
        Ok(server) => within_timeout(server.shutdown()).await,
        Err(error) => Err(error),
    };
    drop(observer);

    assert!(result.is_ok());
}

#[tokio::test]
async fn only_one_incoming_request_stream_is_permitted() {
    let connection = a_connection().await;
    let first = within_timeout(connection.peer.open_bi()).await.unwrap();

    let second_is_pending = is_pending(connection.peer.open_bi()).await;
    drop(first);
    connection.close().await;

    assert!(second_is_pending);
}

#[tokio::test]
async fn incoming_unidirectional_streams_are_not_permitted() {
    let connection = a_connection().await;

    let is_pending = is_pending(connection.peer.open_uni()).await;
    connection.close().await;

    assert!(is_pending);
}

#[tokio::test]
async fn nonempty_incoming_datagrams_are_supported() {
    let connection = a_connection().await;

    let result = connection.peer.send_datagram(a_datagram());
    connection.close().await;

    assert!(result.is_ok());
}

#[tokio::test]
async fn the_custom_datagram_receive_budget_is_advertised_to_the_peer() {
    let connection = a_connection_with_custom_datagram_receive_budget().await;

    let maximum = connection.peer.max_datagram_size();
    connection.close().await;

    assert!(matches!(maximum, Some(bytes) if (1..=CUSTOM_DATAGRAM_RECEIVE_BYTES).contains(&bytes)));
}

#[tokio::test]
async fn applying_resource_limits_preserves_the_custom_idle_timeout() {
    let connection = a_connection_with_custom_idle_timeout().await;

    let closed = tokio::time::timeout(CUSTOM_IDLE_TIMEOUT * 2, connection.peer.closed()).await;
    connection.close().await;

    assert!(matches!(
        closed,
        Ok(communication::quic::ConnectionError::TimedOut)
    ));
}
