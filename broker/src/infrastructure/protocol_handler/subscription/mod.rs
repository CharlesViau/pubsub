mod mapper;
mod request;

use super::framed_request::FramedRequestHandler;
use crate::application::subscriptions::SubscriptionManager;
use crate::domain::client::ClientId;
use protocol::FrameCodec;
pub(super) use request::Subscription;

pub type SubscriptionHandler<S> = FramedRequestHandler<Subscription<S>>;

impl<S: SubscriptionManager> SubscriptionHandler<S> {
    pub fn new(subscriptions: S, client_id: ClientId, codec: FrameCodec) -> Self {
        Self::with_strategy(Subscription::new(subscriptions, client_id), codec)
    }
}
