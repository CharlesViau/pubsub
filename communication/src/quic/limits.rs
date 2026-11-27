//! The connection limits of the protocol's two roles.
//!
//! The limits themselves belong to the transport. What the protocol adds is
//! how many streams each role lets the other open, and the size of the
//! largest message the windows must hold.

use super::{
    ClientConfig, ConnectionLimits, ConnectionLimitsError, LimitServerError, PeerStreams,
    ServerConfig,
};
use crate::MessageLimits;

/// The most lanes a relay may spread a client's reliable deliveries over.
///
/// Each lane is a stream the relay opens towards the client, so this is also
/// the number of delivery streams every client accepts.
pub const MAX_RELIABLE_LANES: usize = 64;

/// What a client may open towards the relay: the stream of its requests.
const OPENED_BY_A_CLIENT: PeerStreams = PeerStreams {
    bidirectional: 1,
    unidirectional: 0,
};

/// What the relay may open towards a client: one delivery stream for each
/// reliable lane.
const OPENED_BY_THE_RELAY: PeerStreams = PeerStreams {
    bidirectional: 0,
    unidirectional: MAX_RELIABLE_LANES as u32,
};

pub(crate) fn limit_server(
    server: ServerConfig,
    limits: &ConnectionLimits,
    messages: MessageLimits,
) -> Result<ServerConfig, LimitServerError> {
    limits.apply_to_server(server, OPENED_BY_A_CLIENT, messages.max_message_bytes())
}

pub(crate) fn limit_client(
    client: ClientConfig,
    limits: &ConnectionLimits,
    messages: MessageLimits,
) -> Result<ClientConfig, ConnectionLimitsError> {
    limits.apply_to_client(client, OPENED_BY_THE_RELAY, messages.max_message_bytes())
}

/// Gives a client the default limits, in place of the QUIC library's own
/// defaults, which know nothing of the protocol.
pub(super) fn with_default_client_limits(client: ClientConfig) -> ClientConfig {
    limit_client(
        client,
        &ConnectionLimits::default(),
        MessageLimits::default(),
    )
    .expect("the default connection limits hold the default largest message")
}
