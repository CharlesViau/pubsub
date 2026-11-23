mod dispatch;
mod error;
mod handler;

#[cfg(test)]
#[path = "../../tests/request_processor/mod.rs"]
mod tests;

pub use error::RequestProcessingError;
pub use handler::RequestHandler;

use crate::MessageLimits;
use protocol::{Frame, FrameServerProtocol, Packet, ServerProtocol};

#[derive(Debug, PartialEq, Eq)]
pub struct ProcessedRequest<PublicationOutput> {
    pub consumed: usize,
    pub publication: Option<PublicationOutput>,
}

pub struct RequestProcessor<Handler> {
    handler: Handler,
    protocol: FrameServerProtocol,
}

impl<Handler: RequestHandler> RequestProcessor<Handler> {
    pub fn new(handler: Handler, limits: MessageLimits) -> Self {
        Self {
            handler,
            protocol: FrameServerProtocol::new(limits.codec()),
        }
    }

    pub async fn handle_next(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<Option<ProcessedRequest<Handler::PublicationOutput>>, Handler::Error> {
        process_next(&self.handler, &self.protocol, input, output).await
    }

    pub async fn handle_unreliable_publication(
        &self,
        input: &[u8],
    ) -> Result<Option<Handler::PublicationOutput>, Handler::Error> {
        let request = self
            .protocol
            .decode_unreliable_request(input)
            .map_err(RequestProcessingError::from)?;
        match request {
            Packet::Publish(publication) => Ok(self.handler.publish(publication).await?.ok()),
            Packet::SendToClient(message) => {
                let _ = self.handler.send_to_client(message).await?;
                Ok(None)
            }
            _ => Err(RequestProcessingError::UnexpectedRequest.into()),
        }
    }
}

async fn process_next<Handler: RequestHandler>(
    handler: &Handler,
    protocol: &impl ServerProtocol,
    input: &[u8],
    output: &mut Vec<u8>,
) -> Result<Option<ProcessedRequest<Handler::PublicationOutput>>, Handler::Error> {
    let Some(request) = protocol
        .decode_request(input)
        .map_err(RequestProcessingError::from)?
    else {
        return Ok(None);
    };
    let response = dispatch::respond(handler, request.frame.packet).await?;
    protocol
        .encode_response(
            Frame {
                request_id: request.frame.request_id,
                packet: response.packet,
            },
            output,
        )
        .map_err(|source| RequestProcessingError::EncodeResponse {
            consumed: request.consumed,
            source: source.into(),
        })?;
    Ok(Some(ProcessedRequest {
        consumed: request.consumed,
        publication: response.publication,
    }))
}
