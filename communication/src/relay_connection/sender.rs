use super::session::Session;
use crate::quic::{RequestChannel, UnreliablePublisher};
use crate::{ClientId, Reliability, TopicId};
use crate::{CloseError, RequestError, SendPublicationError};
use std::sync::Arc;

pub struct RelaySender {
    session: Arc<Session>,
    requests: RequestChannel,
    unreliable: UnreliablePublisher,
}

impl RelaySender {
    pub(super) async fn authenticate(
        &mut self,
        access_token: &str,
    ) -> Result<ClientId, RequestError> {
        self.requests
            .authenticate(access_token)
            .await
            .map_err(RequestError::from)
    }

    pub(super) fn new(session: Arc<Session>, requests: RequestChannel) -> Self {
        let unreliable = session.connection.unreliable_publisher();
        Self {
            session,
            requests,
            unreliable,
        }
    }

    pub async fn subscribe(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.requests
            .subscribe(topic_id)
            .await
            .map_err(RequestError::from)
    }

    pub async fn unsubscribe(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.requests
            .unsubscribe(topic_id)
            .await
            .map_err(RequestError::from)
    }

    pub async fn subscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.requests
            .subscribe_client(client_id, topic_id)
            .await
            .map_err(RequestError::from)
    }

    pub async fn unsubscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.requests
            .unsubscribe_client(client_id, topic_id)
            .await
            .map_err(RequestError::from)
    }

    pub async fn publish(&mut self, topic_id: TopicId, payload: &[u8]) -> Result<(), RequestError> {
        self.requests
            .publish(topic_id, payload, Reliability::Reliable)
            .await
            .map_err(RequestError::from)
    }

    pub async fn publish_unreliable(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), SendPublicationError> {
        self.unreliable.publish(topic_id, payload)
    }

    pub async fn close(self) -> Result<(), CloseError> {
        self.session.close().await
    }

    pub async fn grant_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.requests
            .grant_publication(client_id, topic_id)
            .await
            .map_err(RequestError::from)
    }

    pub async fn revoke_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.requests
            .revoke_publication(client_id, topic_id)
            .await
            .map_err(RequestError::from)
    }
}
