use super::tls::flow_controlled_tls;
use crate::MessageLimits;
use crate::quic::{
    ConnectionLimitsError, ServerCommunicationConfig, ServerCommunicationConfigError, ServerConfig,
};
use protocol::minimum_server_frame_length;
use std::num::NonZeroUsize;
use std::time::Duration;

pub fn a_config() -> ServerCommunicationConfig {
    ServerCommunicationConfig::default()
}

pub fn a_tls_config() -> ServerConfig {
    let (server, client) = flow_controlled_tls();
    drop(client);
    server
}

pub fn invalid_configurations() -> [(ServerCommunicationConfig, ServerCommunicationConfigError); 3]
{
    let minimum = minimum_server_frame_length();
    let mut frame = a_config();
    frame.message_limits = MessageLimits::new(NonZeroUsize::new(minimum - 1).unwrap());
    let mut window = a_config();
    let frame_limit = window.message_limits.max_message_bytes();
    window.connection_limits.receive_window_bytes = NonZeroUsize::new(frame_limit - 1).unwrap();
    let mut deadline = a_config();
    deadline.request_timeouts.frame_completion = Duration::MAX;
    [
        (
            frame,
            ServerCommunicationConfigError::FrameLimitTooSmall {
                configured: minimum - 1,
                minimum,
            },
        ),
        (
            window,
            ConnectionLimitsError::ReceiveWindowTooSmall {
                configured: frame_limit - 1,
                minimum: frame_limit,
            }
            .into(),
        ),
        (
            deadline,
            ServerCommunicationConfigError::InvalidFrameCompletionTimeout,
        ),
    ]
}
