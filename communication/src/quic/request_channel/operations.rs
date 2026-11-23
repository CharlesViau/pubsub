use super::{RequestChannel, RequestExchangeError};
use crate::{ClientId, MessageError, Reliability, TopicId};
use protocol::{
    AuthenticationRequest, ClientSubscription, DirectMessage, Packet, ProtocolError,
    PublicationPermission, Publish, ReplyOutcome,
};

impl RequestChannel {
    pub async fn authenticate(
        &mut self,
        access_token: &str,
    ) -> Result<ClientId, RequestExchangeError> {
        let outcome = self
            .execute(Packet::Authenticate(AuthenticationRequest::new(
                access_token,
            )))
            .await?;
        request_result(outcome)?
            .ok_or_else(|| MessageError::from(ProtocolError::UnexpectedPacket).into())
    }

    pub async fn publish(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
        reliability: Reliability,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::Publish(Publish {
            topic_id,
            reliability,
            payload,
        }))
        .await
    }

    pub async fn send_to_client(
        &mut self,
        client_id: ClientId,
        payload: &[u8],
        reliability: Reliability,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::SendToClient(DirectMessage {
            client_id,
            reliability,
            payload,
        }))
        .await
    }

    pub async fn create_topic(&mut self, topic_id: TopicId) -> Result<(), RequestExchangeError> {
        self.request(Packet::CreateTopic(topic_id)).await
    }

    pub async fn remove_topic(&mut self, topic_id: TopicId) -> Result<(), RequestExchangeError> {
        self.request(Packet::RemoveTopic(topic_id)).await
    }

    pub async fn disconnect_client(
        &mut self,
        client_id: ClientId,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::DisconnectClient(client_id)).await
    }

    pub async fn subscribe(&mut self, topic_id: TopicId) -> Result<(), RequestExchangeError> {
        self.request(Packet::Subscribe(topic_id)).await
    }

    pub async fn unsubscribe(&mut self, topic_id: TopicId) -> Result<(), RequestExchangeError> {
        self.request(Packet::Unsubscribe(topic_id)).await
    }

    pub async fn subscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::SubscribeClient(ClientSubscription {
            client_id,
            topic_id,
        }))
        .await
    }

    pub async fn unsubscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::UnsubscribeClient(ClientSubscription {
            client_id,
            topic_id,
        }))
        .await
    }

    pub async fn grant_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::GrantPublication(PublicationPermission {
            client_id,
            topic_id,
        }))
        .await
    }

    pub async fn revoke_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestExchangeError> {
        self.request(Packet::RevokePublication(PublicationPermission {
            client_id,
            topic_id,
        }))
        .await
    }

    async fn request(&mut self, packet: Packet<'_>) -> Result<(), RequestExchangeError> {
        request_result(self.execute(packet).await?).map(|_| ())
    }
}

fn request_result(outcome: ReplyOutcome) -> Result<Option<ClientId>, RequestExchangeError> {
    match outcome {
        ReplyOutcome::Accepted => Ok(None),
        ReplyOutcome::Authenticated(client_id) => Ok(Some(client_id)),
        ReplyOutcome::AuthenticationRejected(reason) => {
            Err(RequestExchangeError::AuthenticationRejected(reason))
        }
        ReplyOutcome::PublishRejected(reason) => Err(RequestExchangeError::PublishRejected(reason)),
        ReplyOutcome::SubscriptionRejected(reason) => {
            Err(RequestExchangeError::SubscriptionRejected(reason))
        }
        ReplyOutcome::PublicationPermissionRejected(reason) => {
            Err(RequestExchangeError::PublicationPermissionRejected(reason))
        }
        ReplyOutcome::TopicRejected(reason) => Err(RequestExchangeError::TopicRejected(reason)),
        ReplyOutcome::DisconnectRejected(reason) => {
            Err(RequestExchangeError::DisconnectRejected(reason))
        }
    }
}
