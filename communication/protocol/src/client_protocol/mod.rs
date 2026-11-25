mod error;
mod reply;

pub use error::ProtocolError;
pub use reply::{ReplyKind, ReplyOutcome};

use crate::{
    ClientId, Delivery, EncodeError, Frame, FrameCodec, Packet, Reliability, RequestId, TopicId,
    datagram,
};

pub struct ClientProtocol {
    codec: FrameCodec,
}

impl ClientProtocol {
    pub fn new(codec: FrameCodec) -> Self {
        Self { codec }
    }

    pub fn encode_request(
        &self,
        request_id: RequestId,
        packet: Packet<'_>,
        output: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        self.codec.encode_into(Frame { request_id, packet }, output)
    }

    /// Encodes a publication as a datagram, in the compact datagram form.
    pub fn encode_unreliable_publication(
        &self,
        topic_id: TopicId,
        payload: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        datagram::encode_publication(topic_id, payload, output, self.codec.max_frame_length())
    }

    /// Encodes a message for one client as a datagram.
    pub fn encode_unreliable_direct_message(
        &self,
        client_id: ClientId,
        payload: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        datagram::encode_direct_message(client_id, payload, output, self.codec.max_frame_length())
    }

    pub fn decode_reply(
        &self,
        bytes: &[u8],
        request_id: RequestId,
        expected: ReplyKind,
    ) -> Result<ReplyOutcome, ProtocolError> {
        reply::validate_reply(self.decode_frame(bytes)?, request_id, expected)
    }

    /// Reads a datagram from the relay: always one unreliable delivery.
    pub fn decode_unreliable_delivery<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<Delivery<'a>, ProtocolError> {
        Ok(datagram::decode_from_relay(
            bytes,
            self.codec.max_frame_length(),
        )?)
    }

    /// Reads a frame from a delivery stream: always one reliable delivery.
    pub fn decode_reliable_delivery<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<Delivery<'a>, ProtocolError> {
        let frame = self.decode_frame(bytes)?;
        validate_request_id(frame.request_id, RequestId::UNSOLICITED)?;
        let Packet::Delivery(delivery) = frame.packet else {
            return Err(ProtocolError::UnexpectedPacket);
        };
        if delivery.reliability != Reliability::Reliable {
            return Err(ProtocolError::UnexpectedReliability);
        }
        Ok(delivery)
    }

    fn decode_frame<'a>(&self, bytes: &'a [u8]) -> Result<Frame<'a>, ProtocolError> {
        let decoded = self
            .codec
            .decode(bytes)?
            .ok_or(ProtocolError::IncompleteFrame)?;
        if decoded.consumed != bytes.len() {
            return Err(ProtocolError::TrailingBytes);
        }
        Ok(decoded.frame)
    }
}

fn validate_request_id(received: RequestId, expected: RequestId) -> Result<(), ProtocolError> {
    if received != expected {
        return Err(ProtocolError::UnexpectedRequestId { expected, received });
    }
    Ok(())
}
