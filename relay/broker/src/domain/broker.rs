use authentication::AuthenticatedIdentity;
use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::domain::client::{
    Client, ClientConnection, ClientDisconnectReason, ClientId, ClientRole, DeliveryBatch,
    DeliveryBatchError, DeliveryReceipt,
};
use crate::domain::client_registry::{ClientNotConnected, ClientRegistry, DispatchReport};
use crate::domain::message::Message;
use crate::domain::publication_errors::{PublicationPermissionError, RequestPublishError};
use crate::domain::subscription_error::SubscriptionError;
use crate::domain::topic::TopicId;
use crate::domain::topic_registry::TopicRegistry;
use crate::domain::topic_registry::error::{PublishError, TopicLookupError};

#[derive(Default)]
pub struct Broker {
    topics: TopicRegistry,
    clients: ClientRegistry,
}

impl Broker {
    pub fn register_client(&mut self, client: Client) -> bool {
        let topic_ids: Vec<_> = client.subscribed_topic_ids().collect();
        if topic_ids
            .iter()
            .any(|&topic_id| self.topics.ensure_registered(topic_id).is_err())
        {
            self.clients.reject_registration(client);
            return false;
        }
        let client_id = client.id();
        if !self.clients.register(client) {
            return false;
        }
        for topic_id in topic_ids {
            self.topics
                .subscribe(client_id, topic_id)
                .expect("client subscriptions were validated before registration");
        }
        true
    }

    pub fn client_connections(&self) -> Vec<Arc<dyn ClientConnection>> {
        self.clients.connections()
    }

    pub fn register_topic(&mut self, topic_id: TopicId, max_pending_messages: usize) {
        self.topics.register_topic(topic_id, max_pending_messages);
    }

    pub fn connect(
        &mut self,
        client_id: ClientId,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) {
        self.clients
            .connect(client_id, max_pending_messages, connection);
    }

    pub fn connect_with_role(
        &mut self,
        client_id: ClientId,
        role: ClientRole,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) {
        self.clients
            .connect_with_role(client_id, role, max_pending_messages, connection);
    }

    pub fn disconnect(&mut self, client_id: ClientId) {
        self.disconnect_with_reason(client_id, ClientDisconnectReason::Disconnected);
    }

    fn disconnect_with_reason(&mut self, client_id: ClientId, reason: ClientDisconnectReason) {
        let Some(client) = self.clients.disconnect_with_reason(client_id, reason) else {
            return;
        };
        self.topics
            .unsubscribe_from_topics(client.id(), client.subscribed_topic_ids());
    }

    pub fn connect_authenticated_player(
        &mut self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) {
        self.clients.connect_authenticated_player(
            client_id,
            identity,
            max_pending_messages,
            connection,
        );
    }

    pub fn authenticated_identity(&self, client_id: ClientId) -> Option<&AuthenticatedIdentity> {
        self.clients.authenticated_identity(client_id)
    }

    pub fn publish(&mut self, message: Message) -> Result<(), PublishError> {
        self.topics.publish(message)
    }

    pub fn request_publish(
        &mut self,
        client_id: ClientId,
        message: Message,
    ) -> Result<(), RequestPublishError> {
        if let Err(error) = self
            .clients
            .authorize_publication_request(client_id, message.topic_id)
        {
            return Err(RequestPublishError::from_permission_error(error, message));
        }
        self.publish(message).map_err(Into::into)
    }

    pub fn request_grant_publication(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, PublicationPermissionError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        self.topics.ensure_registered(topic_id)?;
        self.clients.grant_publication(client_id, topic_id)
    }

    pub fn request_revoke_publication(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, PublicationPermissionError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        self.topics.ensure_registered(topic_id)?;
        self.clients.revoke_publication(client_id, topic_id)
    }

    pub fn subscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicLookupError> {
        let added = self.topics.subscribe(client_id, topic_id)?;
        if added {
            self.clients.add_subscription(client_id, topic_id);
        }
        Ok(added)
    }

    pub fn unsubscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicLookupError> {
        let removed = self.topics.unsubscribe(client_id, topic_id)?;
        if removed {
            self.clients.remove_subscription(client_id, topic_id);
        }
        Ok(removed)
    }

    pub fn request_subscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, SubscriptionError> {
        self.clients.authorize_subscription_request(client_id)?;
        self.subscribe(client_id, topic_id).map_err(Into::into)
    }

    pub fn request_unsubscribe(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, SubscriptionError> {
        self.clients.authorize_subscription_request(client_id)?;
        self.unsubscribe(client_id, topic_id).map_err(Into::into)
    }

    pub fn request_subscribe_client(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, SubscriptionError> {
        self.clients.authorize_subscription_request(requester_id)?;
        self.clients.ensure_connected(client_id)?;
        self.subscribe(client_id, topic_id).map_err(Into::into)
    }

    pub fn request_unsubscribe_client(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, SubscriptionError> {
        self.clients.authorize_subscription_request(requester_id)?;
        self.clients.ensure_connected(client_id)?;
        self.unsubscribe(client_id, topic_id).map_err(Into::into)
    }

    pub fn dispatch_next_topic_message(
        &mut self,
        topic_id: TopicId,
    ) -> Result<Option<DispatchReport>, TopicLookupError> {
        let Some(dispatch) = self.topics.take_next_dispatch(topic_id)? else {
            return Ok(None);
        };

        let report = self.clients.queue_for_connected_recipients(dispatch);
        for &client_id in report.clients_requiring_resynchronization() {
            self.disconnect_with_reason(
                client_id,
                ClientDisconnectReason::ResynchronizationRequired,
            );
        }
        Ok(Some(report))
    }

    pub fn take_next_message_for_client(
        &mut self,
        client_id: ClientId,
    ) -> Result<Option<Arc<Message>>, ClientNotConnected> {
        self.clients.take_next_message_for_client(client_id)
    }

    pub fn next_delivery_batch(
        &mut self,
        client_id: ClientId,
        completed: Option<DeliveryReceipt>,
        max_messages: NonZeroUsize,
    ) -> Result<Option<DeliveryBatch>, DeliveryBatchError> {
        self.clients
            .next_delivery_batch(client_id, completed, max_messages)
    }
}
