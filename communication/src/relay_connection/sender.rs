use super::session::Session;
use crate::quic::{RequestChannel, UnreliablePublisher};
use crate::{ClientId, PublishRejection, Reliability, TopicId};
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

    /// Reliably publishes several messages in one exchange instead of one
    /// round trip each. Outcomes are returned in the order given; a rejected
    /// publication does not stop the ones after it.
    pub async fn publish_batch(
        &mut self,
        publications: &[(TopicId, &[u8])],
    ) -> Result<Vec<Result<(), PublishRejection>>, RequestError> {
        self.requests
            .publish_batch(publications)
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

    /// Renews the session with a fresh access token for the same identity,
    /// so the relay keeps the connection past the previous token's expiry.
    pub async fn refresh_authentication(
        &mut self,
        access_token: &str,
    ) -> Result<ClientId, RequestError> {
        self.authenticate(access_token).await
    }

    /// Reliably sends a message to one connected client. Services only.
    pub async fn send_to_client(
        &mut self,
        client_id: ClientId,
        payload: &[u8],
    ) -> Result<(), RequestError> {
        self.requests
            .send_to_client(client_id, payload, Reliability::Reliable)
            .await
            .map_err(RequestError::from)
    }

    /// Sends a best-effort datagram to one connected client. Services only.
    pub async fn send_to_client_unreliable(
        &mut self,
        client_id: ClientId,
        payload: &[u8],
    ) -> Result<(), SendPublicationError> {
        self.unreliable.send_to_client(client_id, payload)
    }

    /// Registers a topic at runtime. Services only; creating an existing
    /// topic succeeds.
    pub async fn create_topic(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.requests
            .create_topic(topic_id)
            .await
            .map_err(RequestError::from)
    }

    /// Removes a topic with its subscriptions and publication grants.
    pub async fn remove_topic(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.requests
            .remove_topic(topic_id)
            .await
            .map_err(RequestError::from)
    }

    /// Disconnects a player from the relay. Services only.
    ///
    /// The player's connection ends with
    /// [`ReceiveError::DisconnectedByService`](crate::ReceiveError), and
    /// presence subscribers see
    /// [`DisconnectReason::DisconnectedByService`](crate::DisconnectReason).
    pub async fn disconnect_client(&mut self, client_id: ClientId) -> Result<(), RequestError> {
        self.requests
            .disconnect_client(client_id)
            .await
            .map_err(RequestError::from)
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
