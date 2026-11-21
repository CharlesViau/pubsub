use super::SessionError;
use crate::application::publisher::MessagePublisher;
use crate::infrastructure::protocol_handler::RequestHandler;
use crate::infrastructure::tokio_broker::BrokerHandle;
use protocol::FrameCodec;
use transport::quic::{self, FrameReader};

pub(super) async fn handle_requests<P: MessagePublisher>(
    connection: &quic::Connection,
    handler: RequestHandler<P, BrokerHandle>,
    codec: FrameCodec,
) -> Result<(), SessionError> {
    let (mut replies, requests) = connection.accept_bi().await?;
    let mut reader = FrameReader::new(requests, codec);
    let mut output = Vec::new();
    while let Some(input) = reader.read().await? {
        handler.handle_next(input, &mut output).await?;
        replies.write_all(&output).await?;
        output.clear();
    }
    replies
        .finish()
        .map_err(|_| SessionError::ReplyStreamClosed)?;
    Err(connection.closed().await.into())
}
