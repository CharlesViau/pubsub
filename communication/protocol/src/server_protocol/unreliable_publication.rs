use super::{FrameServerProtocol, ServerProtocolError};
use crate::{Packet, Publish, datagram};

impl FrameServerProtocol {
    /// Reads a client datagram: an unreliable publication to a topic, or an
    /// unreliable message addressed to a single client.
    pub fn decode_unreliable_request<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Packet<'a>, ServerProtocolError> {
        Ok(datagram::decode_from_client(
            input,
            self.codec.max_frame_length(),
        )?)
    }

    /// Reads a client datagram that must be a publication to a topic.
    pub fn decode_unreliable_publication<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Publish<'a>, ServerProtocolError> {
        match self.decode_unreliable_request(input)? {
            Packet::Publish(publication) => Ok(publication),
            _ => Err(ServerProtocolError::UnexpectedPacket),
        }
    }
}
