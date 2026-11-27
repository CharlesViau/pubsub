mod client_protocol;
mod codec;
mod datagram;
pub mod quantization;
mod schema;
mod server_protocol;

pub const APPLICATION_PROTOCOL: &[u8] = b"pubsub/12";

// Why a connection was closed, as its peer reads it. Connections and streams
// number their codes apart.

/// The whole endpoint closed on purpose: a client leaving, a relay stopping.
pub const ENDPOINT_SHUTDOWN_CODE: u32 = 0;
/// The connection was ended for a reason that has no code of its own. The
/// text sent with the code says which.
pub const CONNECTION_ENDED_CODE: u32 = 1;
/// The relay dropped a reliable delivery the client could not keep up with,
/// so the client must resynchronize.
pub const RESYNCHRONIZATION_REQUIRED_CODE: u32 = 2;
/// The player's access token expired.
pub const AUTHENTICATION_EXPIRED_CODE: u32 = 3;
/// A service asked the relay to disconnect this client.
pub const DISCONNECTED_BY_SERVICE_CODE: u32 = 4;

/// Why a stream was reset: its writer gave up in the middle of a frame.
pub const ABANDONED_FRAME_STREAM_CODE: u32 = 1;

pub use client_protocol::{ClientProtocol, ProtocolError, ReplyKind, ReplyOutcome};

pub use codec::{
    DEFAULT_MAX_FRAME_LENGTH, DecodeError, DecodedFrame, EncodeError, FrameCodec,
    MAX_FRAME_LENGTH_PREFIX_BYTES, MIN_FRAME_LENGTH_PREFIX_BYTES, PROTOCOL_VERSION,
};
pub use schema::{
    AuthenticationRejection, AuthenticationRequest, ClientId, ClientSubscription, ConnectedClient,
    Delivery, DirectMessage, DisconnectReason, DisconnectRejection, Frame, Packet, PresenceEvent,
    PublicationPermission, PublicationPermissionRejection, Publish, PublishRejection, Reliability,
    RequestId, SubscriptionRejection, TopicId, TopicRejection,
};
pub use server_protocol::{
    FrameServerProtocol, ServerProtocol, ServerProtocolError, minimum_server_frame_length,
};
