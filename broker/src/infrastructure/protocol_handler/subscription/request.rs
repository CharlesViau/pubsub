use super::mapper;
use crate::application::subscriptions::SubscriptionManager;
use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;
use crate::infrastructure::protocol_handler::HandleRequestError;
use crate::infrastructure::protocol_handler::framed_request::RequestStrategy;
use protocol::{DecodedFrame, Frame, Packet};

pub struct Subscription<S> {
    subscriptions: S,
    client_id: ClientId,
}

impl<S> Subscription<S> {
    pub(in crate::infrastructure::protocol_handler) fn new(
        subscriptions: S,
        client_id: ClientId,
    ) -> Self {
        Self {
            subscriptions,
            client_id,
        }
    }
}

impl<S: SubscriptionManager> RequestStrategy for Subscription<S> {
    type Output = usize;

    async fn respond(
        &self,
        request: DecodedFrame<'_>,
    ) -> Result<(Frame<'static>, usize), HandleRequestError> {
        let packet = self.apply_subscription(request.frame.packet).await?;
        Ok((
            Frame {
                request_id: request.frame.request_id,
                packet,
            },
            request.consumed,
        ))
    }
}

impl<S: SubscriptionManager> Subscription<S> {
    async fn apply_subscription(
        &self,
        packet: Packet<'_>,
    ) -> Result<Packet<'static>, HandleRequestError> {
        match packet {
            Packet::Subscribe(topic_id) => {
                let result = self
                    .subscriptions
                    .subscribe(self.client_id, TopicId(topic_id.0))
                    .await?;
                Ok(mapper::subscribe_response(result))
            }
            Packet::Unsubscribe(topic_id) => {
                let result = self
                    .subscriptions
                    .unsubscribe(self.client_id, TopicId(topic_id.0))
                    .await?;
                Ok(mapper::unsubscribe_response(result))
            }
            _ => Err(HandleRequestError::UnexpectedPacket),
        }
    }
}
