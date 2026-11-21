use super::HandleRequestError;
use super::framed_request::{FramedRequestHandler, RequestStrategy};
use super::publication::Publication;
use super::subscription::Subscription;
use crate::application::publisher::MessagePublisher;
use crate::application::subscriptions::SubscriptionManager;
use crate::domain::client::ClientId;
use protocol::{DecodedFrame, Frame, FrameCodec, Packet};

pub type RequestHandler<P, S> = FramedRequestHandler<RequestRouter<P, S>>;

impl<P: MessagePublisher, S: SubscriptionManager> RequestHandler<P, S> {
    pub fn new(publisher: P, subscriptions: S, client_id: ClientId, codec: FrameCodec) -> Self {
        Self::with_strategy(
            RequestRouter {
                publications: Publication::new(publisher),
                subscriptions: Subscription::new(subscriptions, client_id),
            },
            codec,
        )
    }
}

pub struct RequestRouter<P, S> {
    publications: Publication<P>,
    subscriptions: Subscription<S>,
}

impl<P: MessagePublisher, S: SubscriptionManager> RequestStrategy for RequestRouter<P, S> {
    type Output = usize;

    async fn respond(
        &self,
        request: DecodedFrame<'_>,
    ) -> Result<(Frame<'static>, usize), HandleRequestError> {
        match request.frame.packet {
            Packet::Publish(_) => {
                let (response, publication) = self.publications.respond(request).await?;
                Ok((response, publication.consumed))
            }
            Packet::Subscribe(_) | Packet::Unsubscribe(_) => {
                self.subscriptions.respond(request).await
            }
            _ => Err(HandleRequestError::UnexpectedPacket),
        }
    }
}
