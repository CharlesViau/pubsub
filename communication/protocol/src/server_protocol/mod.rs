mod error;
mod minimum_frame_length;
mod unreliable_publication;

use crate::{
    AuthenticationRejection, AuthenticationRequest, DecodedFrame, Delivery, EncodeError, Frame,
    FrameCodec, Packet, Reliability, datagram,
};

pub use error::ServerProtocolError;
pub use minimum_frame_length::minimum_server_frame_length;

pub trait ServerProtocol: Send + Sync {
    fn decode_request<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Option<DecodedFrame<'a>>, ServerProtocolError>;

    fn encode_response(&self, frame: Frame<'_>, output: &mut Vec<u8>) -> Result<(), EncodeError>;

    fn authentication_request<'a>(
        &self,
        packet: Packet<'a>,
    ) -> Result<AuthenticationRequest<'a>, AuthenticationRejection> {
        match packet {
            Packet::Authenticate(request) => Ok(request),
            _ => Err(AuthenticationRejection::Required),
        }
    }

    /// Encodes a delivery in the form of the channel it travels on: a frame
    /// for a reliable one, sent on a stream, and the compact datagram form
    /// for an unreliable one.
    fn encode_delivery(
        &self,
        delivery: Delivery<'_>,
        output: &mut Vec<u8>,
    ) -> Result<(), EncodeError>;
}

pub struct FrameServerProtocol {
    codec: FrameCodec,
}

impl FrameServerProtocol {
    pub fn new(codec: FrameCodec) -> Self {
        Self { codec }
    }
}

impl ServerProtocol for FrameServerProtocol {
    fn decode_request<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Option<DecodedFrame<'a>>, ServerProtocolError> {
        let Some(request) = self.codec.decode(input)? else {
            return Ok(None);
        };
        match request.frame.packet {
            Packet::Publish(_)
            | Packet::SendToClient(_)
            | Packet::Authenticate(_)
            | Packet::CreateTopic(_)
            | Packet::RemoveTopic(_)
            | Packet::DisconnectClient(_)
            | Packet::Subscribe(_)
            | Packet::Unsubscribe(_)
            | Packet::SubscribeClient(_)
            | Packet::UnsubscribeClient(_)
            | Packet::GrantPublication(_)
            | Packet::RevokePublication(_) => Ok(Some(request)),
            _ => Err(ServerProtocolError::UnexpectedPacket),
        }
    }

    fn encode_response(&self, frame: Frame<'_>, output: &mut Vec<u8>) -> Result<(), EncodeError> {
        self.codec.encode_into(frame, output)
    }

    fn encode_delivery(
        &self,
        delivery: Delivery<'_>,
        output: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        match delivery.reliability {
            Reliability::Reliable => self.codec.encode_into(Frame::delivery(delivery), output),
            Reliability::Unreliable => {
                datagram::encode_delivery(delivery, output, self.codec.max_frame_length())
            }
        }
    }
}
