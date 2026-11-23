mod error;
mod guard;
mod operations;
mod pipeline;

pub use error::RequestExchangeError;

use super::{FramedStream, QuicConnection};
use crate::{MessageEncodeError, MessageError};
use guard::ExchangeGuard;
use protocol::{ClientProtocol, FrameCodec, Packet, ReplyKind, ReplyOutcome, RequestId};
use std::time::Duration;

pub struct RequestChannel {
    connection: QuicConnection,
    stream: FramedStream,
    protocol: ClientProtocol,
    buffer: Vec<u8>,
    next_request_id: Option<u64>,
    timeout: Duration,
}

impl RequestChannel {
    pub(super) fn new(
        connection: QuicConnection,
        stream: FramedStream,
        codec: FrameCodec,
        timeout: Duration,
    ) -> Self {
        Self {
            connection,
            stream,
            protocol: ClientProtocol::new(codec),
            buffer: Vec::new(),
            next_request_id: Some(1),
            timeout,
        }
    }

    async fn execute(&mut self, packet: Packet<'_>) -> Result<ReplyOutcome, RequestExchangeError> {
        self.connection.ensure_open()?;
        let expected = ReplyKind::for_request(packet).map_err(MessageError::from)?;
        let request_id = self.prepare_request(packet)?;
        tokio::time::timeout(self.timeout, self.exchange(request_id, expected))
            .await
            .map_err(|_| RequestExchangeError::TimedOut)?
    }

    fn prepare_request(&mut self, packet: Packet<'_>) -> Result<RequestId, RequestExchangeError> {
        let id = self
            .next_request_id
            .ok_or(RequestExchangeError::RequestIdsExhausted)?;
        let request_id = RequestId(id);
        self.buffer.clear();
        self.protocol
            .encode_request(request_id, packet, &mut self.buffer)
            .map_err(MessageEncodeError::from)?;
        self.next_request_id = id.checked_add(1);
        Ok(request_id)
    }

    async fn exchange(
        &mut self,
        request_id: RequestId,
        expected: ReplyKind,
    ) -> Result<ReplyOutcome, RequestExchangeError> {
        let mut guard = ExchangeGuard::new(&self.connection);
        self.stream.write(&self.buffer).await?;
        let bytes = self
            .stream
            .read()
            .await?
            .ok_or(RequestExchangeError::Closed)?;
        let reply = self
            .protocol
            .decode_reply(bytes, request_id, expected)
            .map_err(MessageError::from)?;
        guard.complete();
        Ok(reply)
    }
}
