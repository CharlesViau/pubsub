mod error;

pub use error::{ConfigureServerError, ServerCommunicationConfigError};

use super::{ConnectionLimits, ServerConfig, limits};
use crate::MessageLimits;
use protocol::minimum_server_frame_length;
use std::time::{Duration, Instant};

const DEFAULT_FIRST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_FRAME_COMPLETION_TIMEOUT: Duration = Duration::from_secs(5);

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

    pub fn apply_to(&self, tls: ServerConfig) -> Result<ServerConfig, ConfigureServerError> {
        self.validate()?;
        Ok(limits::limit_server(
            tls,
            &self.connection_limits,
            self.message_limits,
        )?)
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
