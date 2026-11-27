mod connection;
mod delivery_batch;
mod delivery_queue;
mod mailbox;
mod queue_delivery_error;
pub(crate) use crate::domain::client::mailbox::Mailbox;
use crate::domain::client_disconnection_error::ClientDisconnectionError;
use crate::domain::identity_refresh_error::IdentityRefreshError;
use crate::domain::message::Message;
use crate::domain::publication_errors::PublicationPermissionError;
use crate::domain::subscription_error::SubscriptionError;
use crate::domain::topic::TopicId;
use authentication::AuthenticatedIdentity;
pub use connection::{ClientConnection, ClientDisconnectReason, ClientTraffic};
pub use delivery_batch::{
    DeliveryBatch, DeliveryBatchError, DeliveryReceipt, InvalidDeliveryReceipt,
};
pub use delivery_queue::DeliveryQueue;
pub use queue_delivery_error::QueueDeliveryError;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientRole {
    Player,
    Service,
}

pub struct Client {
    id: ClientId,
    role: ClientRole,
    identity: Option<AuthenticatedIdentity>,
    deliveries: Option<DeliveryQueue>,
    connection: Option<Arc<dyn ClientConnection>>,
    subscribed_topic_ids: HashSet<TopicId>,
    publication_topic_ids: HashSet<TopicId>,
}

impl Client {
    pub fn new(
        id: ClientId,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) -> Self {
        Self::new_with_connection(id, ClientRole::Player, max_pending_messages, connection)
    }

    pub fn new_with_connection(
        id: ClientId,
        role: ClientRole,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) -> Self {
        let mut client = Self::disconnected(id);
        client.role = role;
        client.deliveries = Some(DeliveryQueue::new(
            id,
            Mailbox::new(max_pending_messages),
            Arc::clone(&connection),
        ));
        client.connection = Some(connection);
        client
    }

    pub fn new_authenticated_with_connection(
        id: ClientId,
        identity: AuthenticatedIdentity,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) -> Self {
        let mut client = Self::new(id, max_pending_messages, connection);
        client.identity = Some(identity);
        client
    }

    pub(crate) fn disconnected(id: ClientId) -> Self {
        Self {
            id,
            role: ClientRole::Player,
            identity: None,
            deliveries: None,
            connection: None,
            subscribed_topic_ids: HashSet::new(),
            publication_topic_ids: HashSet::new(),
        }
    }

    pub(crate) fn authenticated_identity(&self) -> Option<&AuthenticatedIdentity> {
        self.identity.as_ref()
    }

    pub(crate) fn refresh_identity(
        &mut self,
        identity: AuthenticatedIdentity,
    ) -> Result<(), IdentityRefreshError> {
        if !self.is_connected() {
            return Err(IdentityRefreshError::ClientNotConnected(self.id));
        }
        let current = self
            .identity
            .as_ref()
            .ok_or(IdentityRefreshError::IdentityMismatch(self.id))?;
        if current.issuer() != identity.issuer() || current.subject() != identity.subject() {
            return Err(IdentityRefreshError::IdentityMismatch(self.id));
        }
        self.identity = Some(identity);
        Ok(())
    }

    pub(crate) fn role(&self) -> ClientRole {
        self.role
    }

    pub(crate) fn authorize_subscription_request(&self) -> Result<(), SubscriptionError> {
        if !self.is_connected() {
            return Err(SubscriptionError::ClientNotConnected(self.id));
        }
        if self.role == ClientRole::Player {
            return Err(SubscriptionError::Unauthorized(self.id));
        }
        Ok(())
    }

    /// Whether this client may ask for other clients to be disconnected.
    pub(crate) fn authorize_disconnection_request(&self) -> Result<(), ClientDisconnectionError> {
        if !self.is_connected() {
            return Err(ClientDisconnectionError::ClientNotConnected(self.id));
        }
        if self.role != ClientRole::Service {
            return Err(ClientDisconnectionError::Unauthorized(self.id));
        }
        Ok(())
    }

    /// Whether this client may be disconnected because a service asked.
    /// Services are not: they are run, and stopped, by their operator.
    pub(crate) fn authorize_requested_disconnection(&self) -> Result<(), ClientDisconnectionError> {
        if !self.is_connected() {
            return Err(ClientDisconnectionError::ClientNotConnected(self.id));
        }
        if self.role != ClientRole::Player {
            return Err(ClientDisconnectionError::NotAPlayer(self.id));
        }
        Ok(())
    }

    pub fn is_connected(&self) -> bool {
        self.connection
            .as_ref()
            .is_some_and(|connection| connection.is_open())
    }

    pub(crate) fn connection(&self) -> Option<&Arc<dyn ClientConnection>> {
        self.connection.as_ref()
    }

    pub(crate) fn inherit_subscriptions_from(&mut self, previous: &mut Self) {
        self.subscribed_topic_ids
            .extend(previous.subscribed_topic_ids.drain());
    }

    pub(crate) fn detach_connection_if_shared_with(&mut self, registered: &Self) {
        if matches!((&self.connection, &registered.connection), (Some(incoming), Some(existing))
            if Arc::ptr_eq(incoming, existing))
        {
            self.connection = None;
        }
    }

    pub(crate) fn disconnect(&mut self, reason: ClientDisconnectReason) {
        self.close_connection(reason);
        if let Some(deliveries) = self.deliveries.take() {
            deliveries.close();
        }
        self.identity = None;
        self.publication_topic_ids.clear();
    }

    fn close_connection(&mut self, reason: ClientDisconnectReason) {
        if let Some(connection) = self.connection.take()
            && connection.is_open()
        {
            connection.close(reason);
        }
    }

    pub(crate) fn authorize_publication_request(
        &self,
        topic_id: TopicId,
    ) -> Result<(), PublicationPermissionError> {
        if !self.is_connected() {
            return Err(PublicationPermissionError::ClientNotConnected(self.id));
        }
        if self.role == ClientRole::Service || self.publication_topic_ids.contains(&topic_id) {
            return Ok(());
        }
        Err(PublicationPermissionError::Unauthorized(self.id))
    }

    pub(crate) fn authorize_publication_permission_request(
        &self,
    ) -> Result<(), PublicationPermissionError> {
        if !self.is_connected() {
            return Err(PublicationPermissionError::ClientNotConnected(self.id));
        }
        if self.role != ClientRole::Service {
            return Err(PublicationPermissionError::Unauthorized(self.id));
        }
        Ok(())
    }

    pub(crate) fn grant_publication(&mut self, topic_id: TopicId) -> bool {
        self.publication_topic_ids.insert(topic_id)
    }

    pub(crate) fn revoke_publication(&mut self, topic_id: TopicId) -> bool {
        self.publication_topic_ids.remove(&topic_id)
    }

    pub(crate) fn can_be_forgotten(&self) -> bool {
        self.connection.is_none() && self.subscribed_topic_ids.is_empty()
    }

    pub fn id(&self) -> ClientId {
        self.id
    }

    pub(crate) fn queue_for_delivery(
        &mut self,
        message: Arc<Message>,
    ) -> Result<(), QueueDeliveryError> {
        if !self.is_connected() {
            return Err(QueueDeliveryError::ClientNotConnected(message));
        }
        let Some(deliveries) = &self.deliveries else {
            return Err(QueueDeliveryError::ClientNotConnected(message));
        };
        let notification_required = deliveries
            .enqueue(message)
            .map_err(QueueDeliveryError::MailboxFull)?;
        if notification_required && let Some(connection) = &self.connection {
            connection.request_delivery();
        }
        Ok(())
    }

    pub(crate) fn take_next_message_for_delivery(&mut self) -> Option<Arc<Message>> {
        if !self.is_connected() {
            return None;
        }
        self.deliveries.as_ref()?.dequeue()
    }

    pub(crate) fn next_delivery_batch(
        &mut self,
        completed: Option<DeliveryReceipt>,
        max_messages: NonZeroUsize,
    ) -> Result<Option<DeliveryBatch>, DeliveryBatchError> {
        self.deliveries
            .as_ref()
            .ok_or(DeliveryBatchError::ClientNotConnected(self.id))?
            .next_batch(completed, max_messages)
    }

    /// The handle through which this client's connection collects its
    /// messages without going through the broker.
    pub fn deliveries(&self) -> Option<DeliveryQueue> {
        self.deliveries.clone()
    }

    pub fn add_subscription(&mut self, topic_id: TopicId) -> bool {
        self.subscribed_topic_ids.insert(topic_id)
    }

    pub fn remove_subscription(&mut self, topic_id: TopicId) -> bool {
        self.subscribed_topic_ids.remove(&topic_id)
    }

    pub fn subscribed_topic_ids(&self) -> impl Iterator<Item = TopicId> + '_ {
        self.subscribed_topic_ids.iter().copied()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close_connection(ClientDisconnectReason::Disconnected);
    }
}
