use super::{ConnectionError, FrameReceiver, QuicConnection, ReceiveFrameError};
use crate::{Delivery, MessageError};
use bytes::Bytes;
use protocol::{ClientProtocol, FrameCodec};

#[derive(Debug, thiserror::Error)]
pub enum ReceiveDeliveryError {
    #[error("the QUIC connection closed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("reading the reliable delivery failed: {0}")]
    Frame(#[from] ReceiveFrameError),
    #[error("the delivery violates the protocol: {0}")]
    Protocol(#[from] MessageError),
    #[error("the delivery stream ended")]
    Closed,
}

pub struct DeliveryReceiver {
    connection: QuicConnection,
    reliable: FrameReceiver,
    datagram: Bytes,
    protocol: ClientProtocol,
}

impl DeliveryReceiver {
    pub(super) fn new(connection: QuicConnection, codec: FrameCodec) -> Self {
        Self {
            reliable: connection.reliable_receiver(),
            connection,
            datagram: Bytes::new(),
            protocol: ClientProtocol::new(codec),
        }
    }

    pub async fn receive(&mut self) -> Result<Delivery<'_>, ReceiveDeliveryError> {
        tokio::select! {
            result = self.reliable.read() => {
                let bytes = result?.ok_or(ReceiveDeliveryError::Closed)?;
                Ok(self.protocol
                    .decode_reliable_delivery(bytes)
                    .map_err(MessageError::from)?)
            }
            result = self.connection.read_datagram() => {
                self.datagram = result?;
                Ok(self.protocol
                    .decode_unreliable_delivery(&self.datagram)
                    .map_err(MessageError::from)?)
            }
        }
    }
}
