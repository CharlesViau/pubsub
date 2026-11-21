use super::HandleRequestError;
use protocol::{DecodedFrame, Frame, FrameCodec};
use std::future::Future;

pub trait RequestStrategy: Send + Sync {
    type Output;

    fn respond(
        &self,
        request: DecodedFrame<'_>,
    ) -> impl Future<Output = Result<(Frame<'static>, Self::Output), HandleRequestError>> + Send;
}

pub struct FramedRequestHandler<S> {
    strategy: S,
    codec: FrameCodec,
}

impl<S: RequestStrategy> FramedRequestHandler<S> {
    pub(super) fn with_strategy(strategy: S, codec: FrameCodec) -> Self {
        Self { strategy, codec }
    }

    pub async fn handle_next(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<Option<S::Output>, HandleRequestError> {
        let Some(request) = self.codec.decode(input)? else {
            return Ok(None);
        };
        let (response, outcome) = self.strategy.respond(request).await?;
        self.encode_response(response, request.consumed, output)?;
        Ok(Some(outcome))
    }

    fn encode_response(
        &self,
        response: Frame<'_>,
        consumed: usize,
        output: &mut Vec<u8>,
    ) -> Result<(), HandleRequestError> {
        self.codec
            .encode_into(response, output)
            .map_err(|source| HandleRequestError::EncodeResponse { consumed, source })
    }
}
