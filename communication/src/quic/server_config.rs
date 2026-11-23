mod error;

pub use error::{ConfigureServerError, ServerCommunicationConfigError};

use super::{ServerConfig, TransportConfig, VarInt};
use crate::MessageLimits;
use protocol::minimum_server_frame_length;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

const DEFAULT_RECEIVE_WINDOW_BYTES: usize = 256 * 1024;
const DEFAULT_SEND_WINDOW_BYTES: usize = 256 * 1024;
const DEFAULT_DATAGRAM_RECEIVE_BUFFER_BYTES: usize = 256 * 1024;
const DEFAULT_FIRST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_FRAME_COMPLETION_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_STREAMS_PER_CONNECTION: u32 = 1;
const INCOMING_UNIDIRECTIONAL_STREAMS: u32 = 0;

#[derive(Debug, Clone, Copy)]
pub struct ConnectionLimits {
    pub receive_window_bytes: NonZeroUsize,
    pub send_window_bytes: NonZeroUsize,
    pub datagram_receive_buffer_bytes: NonZeroUsize,
}

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            receive_window_bytes: NonZeroUsize::new(DEFAULT_RECEIVE_WINDOW_BYTES)
                .expect("the default receive window is positive"),
            send_window_bytes: NonZeroUsize::new(DEFAULT_SEND_WINDOW_BYTES)
                .expect("the default send window is positive"),
            datagram_receive_buffer_bytes: NonZeroUsize::new(DEFAULT_DATAGRAM_RECEIVE_BUFFER_BYTES)
                .expect("the default datagram receive buffer is positive"),
        }
    }
}

impl ConnectionLimits {
    fn validate(&self, minimum: usize) -> Result<(), ServerCommunicationConfigError> {
        let receive = self.receive_window_bytes.get();
        if receive < minimum {
            return Err(ServerCommunicationConfigError::ReceiveWindowTooSmall {
                configured: receive,
                minimum,
            });
        }
        VarInt::from_u64(receive as u64)
            .map_err(|_| ServerCommunicationConfigError::ReceiveWindowTooLarge(receive))?;
        let send = self.send_window_bytes.get();
        if send < minimum {
            return Err(ServerCommunicationConfigError::SendWindowTooSmall {
                configured: send,
                minimum,
            });
        }
        Ok(())
    }

    fn apply(&self, transport: &mut TransportConfig) {
        let receive_window = VarInt::from_u64(self.receive_window_bytes.get() as u64)
            .expect("the receive window has been validated");
        transport
            .max_concurrent_bidi_streams(REQUEST_STREAMS_PER_CONNECTION.into())
            .max_concurrent_uni_streams(INCOMING_UNIDIRECTIONAL_STREAMS.into())
            .stream_receive_window(receive_window)
            .receive_window(receive_window)
            .datagram_receive_buffer_size(Some(self.datagram_receive_buffer_bytes.get()))
            .send_window(self.send_window_bytes.get() as u64);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RequestTimeouts {
    pub first_request: Duration,
    pub frame_completion: Duration,
}

impl Default for RequestTimeouts {
    fn default() -> Self {
        Self {
            first_request: DEFAULT_FIRST_REQUEST_TIMEOUT,
            frame_completion: DEFAULT_FRAME_COMPLETION_TIMEOUT,
        }
    }
}

#[derive(Default)]
pub struct ServerCommunicationConfig {
    pub message_limits: MessageLimits,
    pub connection_limits: ConnectionLimits,
    pub request_timeouts: RequestTimeouts,
}

impl ServerCommunicationConfig {
    pub fn validate(&self) -> Result<(), ServerCommunicationConfigError> {
        self.validate_frame_limit()?;
        self.connection_limits
            .validate(self.message_limits.max_message_bytes())?;
        validate_timeout(self.request_timeouts.first_request)
            .ok_or(ServerCommunicationConfigError::InvalidFirstRequestTimeout)?;
        validate_timeout(self.request_timeouts.frame_completion)
            .ok_or(ServerCommunicationConfigError::InvalidFrameCompletionTimeout)?;
        Ok(())
    }

    pub fn apply_to(&self, mut tls: ServerConfig) -> Result<ServerConfig, ConfigureServerError> {
        self.validate()?;
        let mut transport = Arc::try_unwrap(tls.transport)
            .map_err(|_| ConfigureServerError::SharedTransportConfiguration)?;
        self.connection_limits.apply(&mut transport);
        tls.transport = Arc::new(transport);
        Ok(tls)
    }

    fn validate_frame_limit(&self) -> Result<(), ServerCommunicationConfigError> {
        let minimum = minimum_server_frame_length();
        let configured = self.message_limits.max_message_bytes();
        if configured < minimum {
            return Err(ServerCommunicationConfigError::FrameLimitTooSmall {
                configured,
                minimum,
            });
        }
        Ok(())
    }
}

fn validate_timeout(timeout: Duration) -> Option<Instant> {
    if timeout.is_zero() {
        return None;
    }
    Instant::now().checked_add(timeout)
}
