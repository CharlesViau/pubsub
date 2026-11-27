mod connection;
mod values;

pub use connection::*;
pub use values::*;

use std::time::Duration;
use transport::quic::PeerStreams;

/// The largest thing the fixture application sends in one piece.
pub const A_LARGEST_MESSAGE_BYTES: usize = 1024;
pub const A_SHORT_IDLE_TIMEOUT: Duration = Duration::from_millis(300);
pub const A_SHORTER_KEEP_ALIVE: Duration = Duration::from_millis(100);
pub const A_SMALL_DATAGRAM_BUFFER_BYTES: usize = 64;

pub const NO_STREAMS: PeerStreams = PeerStreams {
    bidirectional: 0,
    unidirectional: 0,
};
pub const ONE_TWO_WAY_STREAM: PeerStreams = PeerStreams {
    bidirectional: 1,
    unidirectional: 0,
};
pub const TWO_ONE_WAY_STREAMS: PeerStreams = PeerStreams {
    bidirectional: 0,
    unidirectional: 2,
};
