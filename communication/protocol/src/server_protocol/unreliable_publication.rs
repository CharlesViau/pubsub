use super::{FrameServerProtocol, ServerProtocolError};
use crate::{Packet, Publish, Reliability, RequestId};

impl FrameServerProtocol {
    /// Decodes a datagram carrying either an unreliable topic publication or
    /// an unreliable message addressed to a single client.
    pub fn decode_unreliable_request<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Packet<'a>, ServerProtocolError> {
        let decoded = self
            .codec
            .decode(input)?
            .ok_or(ServerProtocolError::IncompleteFrame)?;
        if decoded.consumed != input.len() {
            return Err(ServerProtocolError::TrailingBytes);
        }
        if decoded.frame.request_id != RequestId::UNSOLICITED {
            return Err(ServerProtocolError::UnexpectedRequestId {
                expected: RequestId::UNSOLICITED,
                received: decoded.frame.request_id,
            });
        }
        let reliability = match decoded.frame.packet {
            Packet::Publish(publication) => publication.reliability,
            Packet::SendToClient(message) => message.reliability,
            _ => return Err(ServerProtocolError::UnexpectedPacket),
        };
        if reliability != Reliability::Unreliable {
            return Err(ServerProtocolError::UnexpectedReliability);
        }
        Ok(decoded.frame.packet)
    }

    pub fn decode_unreliable_publication<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Publish<'a>, ServerProtocolError> {
        let decoded = self
            .codec
            .decode(input)?
            .ok_or(ServerProtocolError::IncompleteFrame)?;
        if decoded.consumed != input.len() {
            return Err(ServerProtocolError::TrailingBytes);
        }
        if decoded.frame.request_id != RequestId::UNSOLICITED {
            return Err(ServerProtocolError::UnexpectedRequestId {
                expected: RequestId::UNSOLICITED,
                received: decoded.frame.request_id,
            });
        }
        let Packet::Publish(publication) = decoded.frame.packet else {
            return Err(ServerProtocolError::UnexpectedPacket);
        };
        if publication.reliability != Reliability::Unreliable {
            return Err(ServerProtocolError::UnexpectedReliability);
        }
        Ok(publication)
    }
}
