mod mapper;

use super::HandleRequestError;
use super::framed_request::{FramedRequestHandler, RequestStrategy};
use crate::application::publisher::MessagePublisher;
use crate::domain::client_registry::DispatchReport;
use protocol::{DecodedFrame, Frame, FrameCodec, Packet};

pub type PublishHandler<P> = FramedRequestHandler<Publication<P>>;

#[derive(Debug)]
pub struct HandledPublication {
    pub consumed: usize,
    pub dispatch_reports: Vec<DispatchReport>,
}

impl<P: MessagePublisher> PublishHandler<P> {
    pub fn new(publisher: P, codec: FrameCodec) -> Self {
        Self::with_strategy(Publication::new(publisher), codec)
    }
}

pub struct Publication<P> {
    publisher: P,
}

impl<P> Publication<P> {
    pub(super) fn new(publisher: P) -> Self {
        Self { publisher }
    }
}

impl<P: MessagePublisher> RequestStrategy for Publication<P> {
    type Output = HandledPublication;

    async fn respond(
        &self,
        request: DecodedFrame<'_>,
    ) -> Result<(Frame<'static>, HandledPublication), HandleRequestError> {
        let Packet::Publish(publication) = request.frame.packet else {
            return Err(HandleRequestError::UnexpectedPacket);
        };
        let result = self
            .publisher
            .publish(mapper::into_message(publication))
            .await?;
        let (response, dispatch_reports) = mapper::response(request.frame.request_id, result);
        Ok((
            response,
            HandledPublication {
                consumed: request.consumed,
                dispatch_reports,
            },
        ))
    }
}
