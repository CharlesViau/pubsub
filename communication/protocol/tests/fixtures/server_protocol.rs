use super::client_protocol::{accepted_replies, rejected_replies, requests_with_reply_kinds};
use super::{a_delivery, an_access_token};
use protocol::{AuthenticationRequest, FrameCodec, FrameServerProtocol, Packet};
use std::num::NonZeroUsize;

pub const REQUIRED_CONTROL_FRAME_BYTES: usize = 29;

pub struct ServerProtocolBuilder {
    codec: FrameCodec,
}

pub fn a_server_protocol() -> ServerProtocolBuilder {
    ServerProtocolBuilder {
        codec: FrameCodec::default(),
    }
}

impl ServerProtocolBuilder {
    pub fn with_maximum_frame_bytes(mut self, maximum: usize) -> Self {
        self.codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
        self
    }

    pub fn build(self) -> FrameServerProtocol {
        FrameServerProtocol::new(self.codec)
    }
}

pub fn application_requests() -> impl Iterator<Item = Packet<'static>> {
    requests_with_reply_kinds()
        .into_iter()
        .map(|(packet, _)| packet)
        .filter(|packet| !matches!(packet, Packet::Authenticate(_)))
}

pub fn packets_outside_application_requests() -> impl Iterator<Item = Packet<'static>> {
    accepted_replies()
        .into_iter()
        .chain(rejected_replies())
        .map(|(_, packet, _)| packet)
        .chain([
            Packet::Delivery(a_delivery().build()),
            Packet::Authenticate(AuthenticationRequest::new(an_access_token())),
        ])
}

pub fn packets_requiring_authentication() -> impl Iterator<Item = Packet<'static>> {
    application_requests()
        .chain(packets_outside_application_requests())
        .filter(|packet| !matches!(packet, Packet::Authenticate(_)))
}
