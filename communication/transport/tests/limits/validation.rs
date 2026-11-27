use crate::fixtures::limits::*;
use std::time::Duration;
use transport::quic::ConnectionLimitsError;

#[test]
fn the_default_limits_hold_the_largest_message() {
    let limits = some_limits().build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Ok(()));
}

#[test]
fn a_receive_window_that_cannot_hold_the_largest_message_is_refused() {
    let limits = some_limits()
        .with_receive_window(A_LARGEST_MESSAGE_BYTES - 1)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(
        result,
        Err(ConnectionLimitsError::ReceiveWindowTooSmall {
            configured: A_LARGEST_MESSAGE_BYTES - 1,
            minimum: A_LARGEST_MESSAGE_BYTES,
        })
    );
}

#[test]
fn a_send_window_that_cannot_hold_the_largest_message_is_refused() {
    let limits = some_limits()
        .with_send_window(A_LARGEST_MESSAGE_BYTES - 1)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(
        result,
        Err(ConnectionLimitsError::SendWindowTooSmall {
            configured: A_LARGEST_MESSAGE_BYTES - 1,
            minimum: A_LARGEST_MESSAGE_BYTES,
        })
    );
}

#[test]
fn windows_that_hold_exactly_the_largest_message_are_accepted() {
    let limits = some_limits()
        .with_receive_window(A_LARGEST_MESSAGE_BYTES)
        .with_send_window(A_LARGEST_MESSAGE_BYTES)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Ok(()));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn a_receive_window_larger_than_quic_can_represent_is_refused() {
    let limits = some_limits().with_receive_window(usize::MAX).build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(
        result,
        Err(ConnectionLimitsError::ReceiveWindowTooLarge(usize::MAX))
    );
}

#[test]
fn a_keep_alive_interval_of_zero_is_refused() {
    let limits = some_limits().with_keep_alive(Duration::ZERO).build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Err(ConnectionLimitsError::InvalidKeepAliveInterval));
}

#[test]
fn an_idle_timeout_of_zero_is_refused() {
    let limits = some_limits()
        .without_keep_alive()
        .with_idle_timeout(Duration::ZERO)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Err(ConnectionLimitsError::InvalidIdleTimeout));
}

#[test]
fn an_idle_timeout_longer_than_quic_can_represent_is_refused() {
    let limits = some_limits()
        .without_keep_alive()
        .with_idle_timeout(Duration::MAX)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Err(ConnectionLimitsError::InvalidIdleTimeout));
}

#[test]
fn a_keep_alive_interval_as_long_as_the_idle_timeout_is_refused() {
    let limits = some_limits()
        .with_keep_alive(A_SHORT_IDLE_TIMEOUT)
        .with_idle_timeout(A_SHORT_IDLE_TIMEOUT)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(
        result,
        Err(ConnectionLimitsError::KeepAliveNotBelowIdleTimeout)
    );
}

#[test]
fn an_idle_timeout_without_keep_alives_is_accepted() {
    let limits = some_limits()
        .without_keep_alive()
        .with_idle_timeout(A_SHORT_IDLE_TIMEOUT)
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Ok(()));
}

#[test]
fn a_keep_alive_interval_that_overflows_the_clock_is_refused() {
    let limits = some_limits().with_keep_alive(Duration::MAX).build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Err(ConnectionLimitsError::InvalidKeepAliveInterval));
}

#[test]
fn an_idle_timeout_that_rounds_down_to_zero_is_refused() {
    let limits = some_limits()
        .without_keep_alive()
        .with_idle_timeout(Duration::from_micros(999))
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(result, Err(ConnectionLimitsError::InvalidIdleTimeout));
}

#[test]
fn a_keep_alive_must_precede_the_encoded_idle_timeout() {
    let limits = some_limits()
        .with_keep_alive(Duration::from_millis(1))
        .with_idle_timeout(Duration::from_micros(1_999))
        .build();

    let result = limits.validate(A_LARGEST_MESSAGE_BYTES);

    assert_eq!(
        result,
        Err(ConnectionLimitsError::KeepAliveNotBelowIdleTimeout)
    );
}
