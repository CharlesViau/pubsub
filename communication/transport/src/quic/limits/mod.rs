//! How much a connection may buffer and how it is kept alive.
//!
//! The same limits serve both ends of a connection. What differs between a
//! client and a server is how many streams each lets the other open: the
//! application protocol decides that and passes it in as [`PeerStreams`].

mod error;

pub use error::{ConnectionLimitsError, LimitServerError};

use quinn::{ClientConfig, ServerConfig, TransportConfig, VarInt};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

const DEFAULT_RECEIVE_WINDOW_BYTES: usize = 256 * 1024;
const DEFAULT_SEND_WINDOW_BYTES: usize = 256 * 1024;
const DEFAULT_DATAGRAM_RECEIVE_BUFFER_BYTES: usize = 256 * 1024;
const DEFAULT_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy)]
pub struct ConnectionLimits {
    pub receive_window_bytes: NonZeroUsize,
    pub send_window_bytes: NonZeroUsize,
    pub datagram_receive_buffer_bytes: NonZeroUsize,
    /// Period of silence after which this end sends a keep-alive packet, so
    /// that quiet but healthy connections are not closed by the idle timeout.
    /// `None` disables keep-alives.
    pub keep_alive_interval: Option<Duration>,
    /// Silence after which a connection is considered dead. `None` keeps the
    /// idle timeout the configuration already has, which for a client is the
    /// QUIC library's default.
    pub idle_timeout: Option<Duration>,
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
            keep_alive_interval: Some(DEFAULT_KEEP_ALIVE_INTERVAL),
            idle_timeout: None,
        }
    }
}

/// How many streams the other end of a connection may have open at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerStreams {
    /// Streams the peer opens and both ends write on.
    pub bidirectional: u32,
    /// Streams the peer opens and only it writes on.
    pub unidirectional: u32,
}

impl ConnectionLimits {
    /// Checks that the limits can be applied.
    ///
    /// `largest_message_bytes` is the largest thing the application sends in
    /// one piece: both windows must be able to hold it.
    pub fn validate(&self, largest_message_bytes: usize) -> Result<(), ConnectionLimitsError> {
        self.validate_windows(largest_message_bytes)?;
        self.validate_liveness()
    }

    /// Limits the connections a server accepts, whose clients may open
    /// `streams`.
    ///
    /// The limits are written over the transport settings `server` already
    /// has, so the settings they do not cover are kept. For that, `server`
    /// must be the only owner of those settings.
    pub fn apply_to_server(
        &self,
        mut server: ServerConfig,
        streams: PeerStreams,
        largest_message_bytes: usize,
    ) -> Result<ServerConfig, LimitServerError> {
        self.validate(largest_message_bytes)?;
        let mut transport = Arc::try_unwrap(server.transport)
            .map_err(|_| LimitServerError::SharedTransportConfiguration)?;
        self.write_to(&mut transport, streams);
        server.transport = Arc::new(transport);
        Ok(server)
    }

    /// Limits the connection a client opens, whose server may open `streams`.
    ///
    /// The transport settings of `client` are replaced: the QUIC library
    /// gives no access to the ones a client configuration already has.
    pub fn apply_to_client(
        &self,
        mut client: ClientConfig,
        streams: PeerStreams,
        largest_message_bytes: usize,
    ) -> Result<ClientConfig, ConnectionLimitsError> {
        self.validate(largest_message_bytes)?;
        let mut transport = TransportConfig::default();
        self.write_to(&mut transport, streams);
        client.transport_config(Arc::new(transport));
        Ok(client)
    }

    fn validate_windows(&self, minimum: usize) -> Result<(), ConnectionLimitsError> {
        let receive = self.receive_window_bytes.get();
        if receive < minimum {
            return Err(ConnectionLimitsError::ReceiveWindowTooSmall {
                configured: receive,
                minimum,
            });
        }
        VarInt::from_u64(receive as u64)
            .map_err(|_| ConnectionLimitsError::ReceiveWindowTooLarge(receive))?;
        let send = self.send_window_bytes.get();
        if send < minimum {
            return Err(ConnectionLimitsError::SendWindowTooSmall {
                configured: send,
                minimum,
            });
        }
        Ok(())
    }

    fn validate_liveness(&self) -> Result<(), ConnectionLimitsError> {
        if self.keep_alive_interval.is_some_and(|interval| {
            interval.is_zero() || Instant::now().checked_add(interval).is_none()
        }) {
            return Err(ConnectionLimitsError::InvalidKeepAliveInterval);
        }
        let Some(idle_timeout) = self.idle_timeout else {
            return Ok(());
        };
        let milliseconds = u64::try_from(idle_timeout.as_millis())
            .ok()
            .filter(|&milliseconds| milliseconds > 0 && VarInt::from_u64(milliseconds).is_ok())
            .ok_or(ConnectionLimitsError::InvalidIdleTimeout)?;
        let encoded_timeout = Duration::from_millis(milliseconds);
        if Instant::now().checked_add(encoded_timeout).is_none() {
            return Err(ConnectionLimitsError::InvalidIdleTimeout);
        }
        if self
            .keep_alive_interval
            .is_some_and(|interval| interval >= encoded_timeout)
        {
            return Err(ConnectionLimitsError::KeepAliveNotBelowIdleTimeout);
        }
        Ok(())
    }

    fn write_to(&self, transport: &mut TransportConfig, streams: PeerStreams) {
        let receive_window = VarInt::from_u64(self.receive_window_bytes.get() as u64)
            .expect("the receive window has been validated");
        transport
            .max_concurrent_bidi_streams(streams.bidirectional.into())
            .max_concurrent_uni_streams(streams.unidirectional.into())
            .stream_receive_window(receive_window)
            .receive_window(receive_window)
            .datagram_receive_buffer_size(Some(self.datagram_receive_buffer_bytes.get()))
            .send_window(self.send_window_bytes.get() as u64)
            .keep_alive_interval(self.keep_alive_interval);
        if let Some(idle_timeout) = self.idle_timeout {
            let milliseconds = VarInt::from_u64(idle_timeout.as_millis() as u64)
                .expect("the idle timeout has been validated");
            transport.max_idle_timeout(Some(milliseconds.into()));
        }
    }
}
