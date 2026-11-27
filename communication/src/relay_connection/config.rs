use crate::{MessageLimits, quic};
use std::net::SocketAddr;
use std::time::Duration;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct RelayConnectionConfig {
    pub server_address: SocketAddr,
    pub server_name: String,
    pub connection_config: quic::ClientConfig,
    pub message_limits: MessageLimits,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub shutdown_timeout: Duration,
    pub access_token: Option<String>,
}

impl RelayConnectionConfig {
    pub fn new(
        server_address: SocketAddr,
        server_name: impl Into<String>,
        connection_config: quic::ClientConfig,
    ) -> Self {
        Self {
            server_address,
            server_name: server_name.into(),
            connection_config,
            message_limits: MessageLimits::default(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            access_token: None,
        }
    }

    pub fn with_access_token(mut self, access_token: impl Into<String>) -> Self {
        self.access_token = Some(access_token.into());
        self
    }

    /// Replaces the connection limits of `connection_config`, which are the
    /// default ones when it comes from [`quic::tls`].
    ///
    /// Both windows must hold the largest message, so change
    /// `message_limits` before calling this, not after.
    pub fn with_connection_limits(
        mut self,
        limits: quic::ConnectionLimits,
    ) -> Result<Self, quic::ConnectionLimitsError> {
        self.connection_config =
            quic::limit_client(self.connection_config, &limits, self.message_limits)?;
        Ok(self)
    }
}
