mod client_protocol;
mod codec;
mod datagram;
pub mod quantization;
mod schema;
mod server_protocol;

pub const APPLICATION_PROTOCOL: &[u8] = b"pubsub/11";
pub const RESYNCHRONIZATION_REQUIRED_CODE: u32 = 2;
pub const AUTHENTICATION_EXPIRED_CODE: u32 = 3;
pub const DISCONNECTED_BY_SERVICE_CODE: u32 = 4;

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
