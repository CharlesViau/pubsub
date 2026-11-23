use super::{
    CloseError, ConnectError, ReceiveError, RelayConnectionConfig, RelayReceiver, RelaySender,
    RequestError, SendPublicationError, connect,
};

use crate::{ClientId, Delivery, TopicId};

pub struct RelayConnection {
    pub(super) client_id: Option<ClientId>,
    pub(super) sender: RelaySender,
    pub(super) receiver: RelayReceiver,
}

impl RelayConnection {
    pub fn client_id(&self) -> Option<ClientId> {
        self.client_id
    }

    pub async fn connect(config: RelayConnectionConfig) -> Result<Self, ConnectError> {
        tokio::time::timeout(config.connect_timeout, connect::connect(config))
            .await
            .map_err(|_| ConnectError::TimedOut)?
    }

    pub async fn subscribe(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.sender.subscribe(topic_id).await
    }

    pub async fn unsubscribe(&mut self, topic_id: TopicId) -> Result<(), RequestError> {
        self.sender.unsubscribe(topic_id).await
    }

    pub async fn subscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.sender.subscribe_client(client_id, topic_id).await
    }

    pub async fn unsubscribe_client(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.sender.unsubscribe_client(client_id, topic_id).await
    }

    pub async fn publish(&mut self, topic_id: TopicId, payload: &[u8]) -> Result<(), RequestError> {
        self.sender.publish(topic_id, payload).await
    }

    pub async fn publish_unreliable(
        &mut self,
        topic_id: TopicId,
        payload: &[u8],
    ) -> Result<(), SendPublicationError> {
        self.sender.publish_unreliable(topic_id, payload).await
    }

    pub async fn grant_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.sender.grant_publication(client_id, topic_id).await
    }

    pub async fn revoke_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), RequestError> {
        self.sender.revoke_publication(client_id, topic_id).await
    }

    pub async fn receive(&mut self) -> Result<Delivery<'_>, ReceiveError> {
        self.receiver.receive().await
    }

    pub fn split(self) -> (RelaySender, RelayReceiver) {
        (self.sender, self.receiver)
    }

    pub async fn close(self) -> Result<(), CloseError> {
        self.sender.close().await
    }
}
