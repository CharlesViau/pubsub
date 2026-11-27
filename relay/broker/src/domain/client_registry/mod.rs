mod dispatch_report;
mod error;

use crate::domain::client::{
    Client, ClientConnection, ClientDisconnectReason, ClientId, ClientRole, DeliveryBatch,
    DeliveryBatchError, DeliveryQueue, DeliveryReceipt,
};
use crate::domain::client_disconnection_error::ClientDisconnectionError;
pub use crate::domain::client_registry::error::{ClientNotConnected, QueueMessageError};
use crate::domain::identity_refresh_error::IdentityRefreshError;
use crate::domain::message::Message;
use crate::domain::publication_errors::PublicationPermissionError;
use crate::domain::subscription_error::SubscriptionError;
use crate::domain::topic::{Dispatch, TopicId};
use authentication::AuthenticatedIdentity;
pub use dispatch_report::DispatchReport;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Owns clients and their pending, in-memory deliveries.
#[derive(Default)]
pub(crate) struct ClientRegistry {
    clients: HashMap<ClientId, Client>,
}

impl ClientRegistry {
    pub(crate) fn register(&mut self, mut client: Client) -> bool {
        if !client.is_connected() {
            self.reject_registration(client);
            return false;
        }
        if self
            .clients
            .get(&client.id())
            .and_then(Client::connection)
            .is_some()
        {
            self.reject_registration(client);
            return false;
        }
        if let Some(existing) = self.clients.get_mut(&client.id()) {
            client.inherit_subscriptions_from(existing);
        }
        self.clients.insert(client.id(), client);
        true
    }

    pub(crate) fn reject_registration(&self, mut client: Client) {
        if let Some(existing) = self.clients.get(&client.id()) {
            client.detach_connection_if_shared_with(existing);
        }
    }

    pub(crate) fn delivery_queue(&self, client_id: ClientId) -> Option<DeliveryQueue> {
        self.clients.get(&client_id).and_then(Client::deliveries)
    }

    pub(crate) fn connections(&self) -> Vec<Arc<dyn ClientConnection>> {
        self.clients
            .values()
            .filter_map(Client::connection)
            .cloned()
            .collect()
    }

    pub(crate) fn connect(
        &mut self,
        client_id: ClientId,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) {
        self.connect_with_role(
            client_id,
            ClientRole::Player,
            max_pending_messages,
            connection,
        );
    }

    pub(crate) fn connect_with_role(
        &mut self,
        client_id: ClientId,
        role: ClientRole,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) {
        self.register(Client::new_with_connection(
            client_id,
            role,
            max_pending_messages,
            connection,
        ));
    }

    pub(crate) fn authorize_subscription_request(
        &self,
        client_id: ClientId,
    ) -> Result<(), SubscriptionError> {
        self.clients
            .get(&client_id)
            .ok_or(SubscriptionError::ClientNotConnected(client_id))?
            .authorize_subscription_request()
    }

    pub(crate) fn ensure_connected(
        &mut self,
        client_id: ClientId,
    ) -> Result<(), SubscriptionError> {
        self.get_connected_client_mut(client_id)
            .map(|_| ())
            .map_err(|_| SubscriptionError::ClientNotConnected(client_id))
    }

    pub(crate) fn connect_authenticated_player(
        &mut self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) -> bool {
        self.register(Client::new_authenticated_with_connection(
            client_id,
            identity,
            max_pending_messages,
            connection,
        ))
    }

    /// Connected clients that authenticated as players, with their identity.
    pub(crate) fn authenticated_clients(
        &self,
    ) -> impl Iterator<Item = (ClientId, &AuthenticatedIdentity)> {
        self.clients
            .values()
            .filter(|client| client.is_connected())
            .filter_map(|client| Some((client.id(), client.authenticated_identity()?)))
    }

    /// Presence carries every player's account identity, so only services
    /// may be subscribed to it.
    pub(crate) fn authorize_presence_subscription(
        &self,
        requester_id: ClientId,
        subscriber_id: ClientId,
    ) -> Result<(), SubscriptionError> {
        let is_service = self
            .clients
            .get(&subscriber_id)
            .is_some_and(|subscriber| subscriber.role() == ClientRole::Service);
        if is_service {
            Ok(())
        } else {
            Err(SubscriptionError::Unauthorized(requester_id))
        }
    }

    pub(crate) fn is_subscribed(&self, client_id: ClientId, topic_id: TopicId) -> bool {
        self.clients
            .get(&client_id)
            .is_some_and(|client| client.subscribed_topic_ids().any(|id| id == topic_id))
    }

    pub(crate) fn revoke_publication_for_all(&mut self, topic_id: TopicId) {
        for client in self.clients.values_mut() {
            client.revoke_publication(topic_id);
        }
    }

    pub(crate) fn authorize_publication_request(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), PublicationPermissionError> {
        self.clients
            .get(&client_id)
            .ok_or(PublicationPermissionError::ClientNotConnected(client_id))?
            .authorize_publication_request(topic_id)
    }

    /// Whether `requester_id` may have `client_id` disconnected.
    pub(crate) fn authorize_client_disconnection(
        &self,
        requester_id: ClientId,
        client_id: ClientId,
    ) -> Result<(), ClientDisconnectionError> {
        self.clients
            .get(&requester_id)
            .ok_or(ClientDisconnectionError::ClientNotConnected(requester_id))?
            .authorize_disconnection_request()?;
        self.clients
            .get(&client_id)
            .ok_or(ClientDisconnectionError::ClientNotConnected(client_id))?
            .authorize_requested_disconnection()
    }

    pub(crate) fn authorize_publication_permission_request(
        &self,
        client_id: ClientId,
    ) -> Result<(), PublicationPermissionError> {
        self.clients
            .get(&client_id)
            .ok_or(PublicationPermissionError::ClientNotConnected(client_id))?
            .authorize_publication_permission_request()
    }

    pub(crate) fn grant_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, PublicationPermissionError> {
        Ok(self
            .get_connected_client_mut(client_id)?
            .grant_publication(topic_id))
    }

    pub(crate) fn revoke_publication(
        &mut self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, PublicationPermissionError> {
        Ok(self
            .get_connected_client_mut(client_id)?
            .revoke_publication(topic_id))
    }

    pub(crate) fn authenticated_identity(
        &self,
        client_id: ClientId,
    ) -> Option<&AuthenticatedIdentity> {
        self.clients
            .get(&client_id)
            .and_then(Client::authenticated_identity)
    }

    pub(crate) fn refresh_identity(
        &mut self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
    ) -> Result<(), IdentityRefreshError> {
        self.clients
            .get_mut(&client_id)
            .ok_or(IdentityRefreshError::ClientNotConnected(client_id))?
            .refresh_identity(identity)
    }

    pub(crate) fn add_subscription(&mut self, client_id: ClientId, topic_id: TopicId) {
        self.clients
            .entry(client_id)
            .or_insert_with(|| Client::disconnected(client_id))
            .add_subscription(topic_id);
    }

    pub(crate) fn remove_subscription(&mut self, client_id: ClientId, topic_id: TopicId) {
        let client = self
            .clients
            .get_mut(&client_id)
            .expect("a subscribed client is registered");
        client.remove_subscription(topic_id);
        if client.can_be_forgotten() {
            self.clients.remove(&client_id);
        }
    }

    pub(crate) fn queue_message_for_client(
        &mut self,
        client_id: ClientId,
        message: &Arc<Message>,
    ) -> Result<(), QueueMessageError> {
        let client = self
            .clients
            .get_mut(&client_id)
            .ok_or(QueueMessageError::ClientNotConnected(client_id))?;

        client
            .queue_for_delivery(Arc::clone(message))
            .map_err(|error| QueueMessageError::from_delivery_error(client_id, error))
    }

    pub(crate) fn take_next_message_for_client(
        &mut self,
        client_id: ClientId,
    ) -> Result<Option<Arc<Message>>, ClientNotConnected> {
        let client = self.get_connected_client_mut(client_id)?;

        Ok(client.take_next_message_for_delivery())
    }

    pub(crate) fn next_delivery_batch(
        &mut self,
        client_id: ClientId,
        completed: Option<DeliveryReceipt>,
        max_messages: NonZeroUsize,
    ) -> Result<Option<DeliveryBatch>, DeliveryBatchError> {
        self.clients
            .get_mut(&client_id)
            .ok_or(DeliveryBatchError::ClientNotConnected(client_id))?
            .next_delivery_batch(completed, max_messages)
    }

    fn get_connected_client_mut(
        &mut self,
        client_id: ClientId,
    ) -> Result<&mut Client, ClientNotConnected> {
        self.clients
            .get_mut(&client_id)
            .filter(|client| client.is_connected())
            .ok_or(ClientNotConnected(client_id))
    }

    pub(crate) fn queue_for_connected_recipients(&mut self, dispatch: Dispatch) -> DispatchReport {
        let mut report = DispatchReport::new(dispatch.message);

        for recipient_id in dispatch.recipient_ids {
            let result = self.queue_message_for_client(recipient_id, &report.message);
            report.record_queue_result(recipient_id, result);
        }

        report
    }

    pub(crate) fn disconnect_with_reason(
        &mut self,
        client_id: ClientId,
        reason: ClientDisconnectReason,
    ) -> Option<Client> {
        let mut client = self.clients.remove(&client_id)?;
        client.disconnect(reason);
        Some(client)
    }
}
