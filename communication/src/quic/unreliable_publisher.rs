use super::QuicConnection;
use crate::{ClientId, MessageEncodeError, SendPublicationError, TopicId};
use bytes::Bytes;
use protocol::{ClientProtocol, FrameCodec};

pub(crate) struct UnreliablePublisher {
    connection: QuicConnection,
    protocol: ClientProtocol,
    buffer: Vec<u8>,
}

impl UnreliablePublisher {
    pub(super) fn new(connection: QuicConnection, codec: FrameCodec) -> Self {
        Self {
            connection,
            protocol: ClientProtocol::new(codec),
            buffer: Vec::new(),
        }
    }

    pub(crate) fn publish(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), SendPublicationError> {
        self.connection.ensure_open()?;
        self.buffer.clear();
        self.protocol
            .encode_unreliable_publication(topic_id, payload, &mut self.buffer)
            .map_err(MessageEncodeError::from)?;
        self.connection
            .send_datagram(Bytes::copy_from_slice(&self.buffer))?;
        Ok(())
    }

    pub(crate) fn send_to_client(
        &mut self,
        client_id: ClientId,
        payload: &[u8],
    ) -> Result<(), SendPublicationError> {
        self.connection.ensure_open()?;
        self.buffer.clear();
        self.protocol
            .encode_unreliable_direct_message(client_id, payload, &mut self.buffer)
            .map_err(MessageEncodeError::from)?;
        self.connection
            .send_datagram(Bytes::copy_from_slice(&self.buffer))?;
        Ok(())
    }
}
