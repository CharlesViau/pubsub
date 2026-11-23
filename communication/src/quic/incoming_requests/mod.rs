mod error;

pub use error::{RequestStreamError, ServeRequestsError};

use super::{FramedStream, QuicConnection};
use crate::{
    AuthenticationRejection, ClientId, Credentials, MessageDecodeError, MessageEncodeError,
    RequestHandler, RequestProcessor,
};
use protocol::{Frame, FrameCodec, FrameServerProtocol, Packet, RequestId, ServerProtocol};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

pub struct IncomingRequests {
    connection: QuicConnection,
    stream: FramedStream,
    codec: FrameCodec,
    response_buffer: Vec<u8>,
    first_deadline: Instant,
    first_request_pending: bool,
    authentication_request_id: Option<RequestId>,
}

impl IncomingRequests {
    pub(super) async fn accept(
        connection: QuicConnection,
        codec: FrameCodec,
        deadline: Instant,
    ) -> Result<Self, RequestStreamError> {
        let stream = timeout_at(deadline, connection.accept_request_stream())
            .await
            .map_err(|_| RequestStreamError::FirstRequestTimedOut)??;
        Ok(Self::with_stream(connection, codec, stream, deadline))
    }

    pub(super) async fn accept_control(
        connection: QuicConnection,
        codec: FrameCodec,
        completion_timeout: Duration,
    ) -> Result<Self, RequestStreamError> {
        let stream = connection.accept_request_stream().await?;
        Ok(Self::with_stream(
            connection,
            codec,
            stream,
            Instant::now() + completion_timeout,
        ))
    }

    fn with_stream(
        connection: QuicConnection,
        codec: FrameCodec,
        stream: FramedStream,
        deadline: Instant,
    ) -> Self {
        Self {
            connection,
            stream,
            codec,
            response_buffer: Vec::new(),
            first_deadline: deadline,
            first_request_pending: true,
            authentication_request_id: None,
        }
    }

    pub async fn receive_authentication(
        &mut self,
    ) -> Result<Result<Credentials<'_>, AuthenticationRejection>, RequestStreamError> {
        let bytes = timeout_at(self.first_deadline, self.stream.read())
            .await
            .map_err(|_| RequestStreamError::FirstRequestTimedOut)??
            .ok_or(RequestStreamError::Closed)?;
        let request = self
            .codec
            .decode(bytes)
            .map_err(MessageDecodeError::from)?
            .ok_or(RequestStreamError::Closed)?;
        self.first_request_pending = false;
        self.authentication_request_id = Some(request.frame.request_id);
        Ok(FrameServerProtocol::new(self.codec).authentication_request(request.frame.packet))
    }

    pub async fn accept_authentication(
        &mut self,
        client_id: ClientId,
    ) -> Result<(), RequestStreamError> {
        self.reply_authentication(Packet::AuthenticationAccepted(client_id))
            .await
    }

    pub async fn reject_authentication(
        &mut self,
        rejection: AuthenticationRejection,
    ) -> Result<(), RequestStreamError> {
        self.reply_authentication(Packet::AuthenticationRejected(rejection))
            .await
    }

    async fn reply_authentication(&mut self, packet: Packet<'_>) -> Result<(), RequestStreamError> {
        let request_id = self
            .authentication_request_id
            .ok_or(RequestStreamError::AuthenticationNotPending)?;
        self.response_buffer.clear();
        FrameServerProtocol::new(self.codec)
            .encode_response(Frame { request_id, packet }, &mut self.response_buffer)
            .map_err(MessageEncodeError::from)?;
        self.stream.write(&self.response_buffer).await?;
        self.response_buffer.clear();
        self.authentication_request_id = None;
        Ok(())
    }

    pub async fn finish_rejection(&mut self) {
        if self.finish().is_ok() {
            let _ = timeout_at(self.first_deadline, self.stream.stopped()).await;
        }
    }

    pub async fn serve<Handler: RequestHandler>(
        &mut self,
        processor: &RequestProcessor<Handler>,
        completion_timeout: Duration,
    ) -> Result<(), ServeRequestsError<Handler::Error>> {
        if !self.respond_to_first_request(processor).await? {
            return self.finish().map_err(ServeRequestsError::Stream);
        }
        self.respond_until_finished(processor, completion_timeout)
            .await?;
        self.finish()?;
        Err(RequestStreamError::Connection(self.connection.closed().await).into())
    }

    async fn respond_to_first_request<Handler: RequestHandler>(
        &mut self,
        processor: &RequestProcessor<Handler>,
    ) -> Result<bool, ServeRequestsError<Handler::Error>> {
        if !self.first_request_pending {
            return Ok(true);
        }
        let received = self
            .respond(
                processor,
                self.first_deadline,
                RequestStreamError::FirstRequestTimedOut,
            )
            .await?;
        self.first_request_pending = false;
        Ok(received)
    }

    async fn respond_until_finished<Handler: RequestHandler>(
        &mut self,
        processor: &RequestProcessor<Handler>,
        completion_timeout: Duration,
    ) -> Result<(), ServeRequestsError<Handler::Error>> {
        while self
            .stream
            .start_frame()
            .await
            .map_err(RequestStreamError::from)?
        {
            self.respond(
                processor,
                Instant::now() + completion_timeout,
                RequestStreamError::FrameCompletionTimedOut,
            )
            .await?;
        }
        Ok(())
    }

    async fn respond<Handler: RequestHandler>(
        &mut self,
        processor: &RequestProcessor<Handler>,
        deadline: Instant,
        timeout_error: RequestStreamError,
    ) -> Result<bool, ServeRequestsError<Handler::Error>> {
        let Some(frame) = timeout_at(deadline, self.stream.read())
            .await
            .map_err(|_| timeout_error)?
            .map_err(RequestStreamError::from)?
        else {
            return Ok(false);
        };
        processor
            .handle_next(frame, &mut self.response_buffer)
            .await
            .map_err(ServeRequestsError::Handler)?;
        self.stream
            .write(&self.response_buffer)
            .await
            .map_err(RequestStreamError::from)?;
        self.response_buffer.clear();
        Ok(true)
    }

    fn finish(&mut self) -> Result<(), RequestStreamError> {
        self.stream
            .finish()
            .map_err(|_| RequestStreamError::ReplyStreamClosed)
    }
}
