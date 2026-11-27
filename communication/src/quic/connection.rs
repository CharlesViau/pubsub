use super::{
    CloseReason, DeliveryReceiver, FrameReceiver, FrameSender, FramedStream, IncomingPublications,
    IncomingRequests, RequestChannel, RequestStreamError, SendDatagramError, UnreliablePublisher,
    tls,
};
use crate::MessageLimits;
use bytes::Bytes;
use protocol::{CONNECTION_ENDED_CODE, FrameCodec};
use std::time::Duration;
use tokio::time::Instant;
use transport::quic::{Connection, ConnectionError, ConnectionStats, VarInt};

const INVALID_EXCHANGE_REASON: &[u8] = b"invalid or incomplete exchange";

#[derive(Clone)]
pub struct QuicConnection {
    connection: Connection,
    codec: FrameCodec,
}

impl QuicConnection {
    pub fn new(connection: Connection, limits: impl Into<MessageLimits>) -> Self {
        Self {
            connection,
            codec: limits.into().codec(),
        }
    }

    pub async fn open_requests(
        &self,
        timeout: Duration,
    ) -> Result<RequestChannel, ConnectionError> {
        let stream = self.open_request_stream().await?;
        Ok(RequestChannel::new(
            self.clone(),
            stream,
            self.codec,
            timeout,
        ))
    }

    pub async fn accept_requests(
        &self,
        deadline: Instant,
    ) -> Result<IncomingRequests, RequestStreamError> {
        IncomingRequests::accept(self.clone(), self.codec, deadline).await
    }

    pub async fn accept_control_requests(
        &self,
        completion_timeout: Duration,
    ) -> Result<IncomingRequests, RequestStreamError> {
        IncomingRequests::accept_control(self.clone(), self.codec, completion_timeout).await
    }

    pub fn unreliable_publications(&self) -> IncomingPublications {
        IncomingPublications::new(self.clone())
    }

    pub(crate) fn unreliable_publisher(&self) -> UnreliablePublisher {
        UnreliablePublisher::new(self.clone(), self.codec)
    }

    pub(crate) fn send_datagram(&self, bytes: Bytes) -> Result<(), SendDatagramError> {
        self.connection.send_datagram(bytes)
    }

    pub(crate) async fn open_request_stream(&self) -> Result<FramedStream, ConnectionError> {
        let (sending, receiving) = self.connection.open_bi().await?;
        Ok(FramedStream::new(sending, receiving, self.codec))
    }

    pub(crate) async fn accept_request_stream(&self) -> Result<FramedStream, ConnectionError> {
        let (sending, receiving) = self.connection.accept_bi().await?;
        Ok(FramedStream::new(sending, receiving, self.codec))
    }

    pub fn frame_sender(&self) -> FrameSender {
        FrameSender::new(self.connection.clone())
    }

    pub(crate) fn reliable_receiver(&self) -> FrameReceiver {
        FrameReceiver::new(self.connection.clone(), self.codec)
    }

    pub fn delivery_receiver(&self) -> DeliveryReceiver {
        DeliveryReceiver::new(self.clone(), self.codec)
    }

    pub(crate) async fn read_datagram(&self) -> Result<Bytes, ConnectionError> {
        self.connection.read_datagram().await
    }

    pub fn ensure_open(&self) -> Result<(), ConnectionError> {
        match self.connection.close_reason() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn abort_incomplete_exchange(&self) {
        if self.connection.close_reason().is_none() {
            self.close_with_explanation(INVALID_EXCHANGE_REASON);
        }
    }

    /// Closes the connection for a reason that has no code of its own; the
    /// peer reads `explanation` as text.
    pub fn close_with_explanation(&self, explanation: &[u8]) {
        self.close(VarInt::from_u32(CONNECTION_ENDED_CODE), explanation);
    }

    fn close(&self, code: VarInt, reason: &[u8]) {
        self.connection.close(code, reason);
    }

    pub fn close_with_reason(&self, reason: CloseReason) {
        self.close_with_details(reason, reason.description());
    }

    pub fn close_with_details(&self, reason: CloseReason, description: &[u8]) {
        self.close(reason.code().into(), description);
    }

    pub async fn closed(&self) -> ConnectionError {
        self.connection.closed().await
    }

    pub fn peer_has_certificate(&self) -> bool {
        tls::peer_has_certificate(&self.connection)
    }

    pub fn stats(&self) -> ConnectionStats {
        self.connection.stats()
    }
}
