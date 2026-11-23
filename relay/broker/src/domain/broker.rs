use authentication::AuthenticatedIdentity;
use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::domain::client::{
    Client, ClientConnection, ClientDisconnectReason, ClientId, ClientRole, DeliveryBatch,
    DeliveryBatchError, DeliveryReceipt,
};
use crate::domain::client_registry::{
    ClientNotConnected, ClientRegistry, DispatchReport, QueueMessageError,
};
use crate::domain::message::{Message, Reliability};
use crate::domain::presence::{Presence, PresenceEncoder, PresenceNotice};
use crate::domain::publication_errors::{PublicationPermissionError, RequestPublishError};
use crate::domain::subscription_error::SubscriptionError;
use crate::domain::topic::TopicId;
use crate::domain::topic_management_error::TopicManagementError;
use crate::domain::topic_registry::TopicRegistry;
use crate::domain::topic_registry::error::{PublishError, TopicLookupError};

const DEFAULT_DYNAMIC_TOPIC_CAPACITY: usize = 256;

/// Rules the host applies to topics that clients manage at runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerSettings {
    /// Topic identifiers from this one upward belong to the host: requests
    /// cannot create, remove, publish to or grant publication on them.
    pub first_reserved_topic: Option<TopicId>,
    /// Topic stamped on messages addressed to a single client. Direct
    /// messages are refused while this is unset.
    pub direct_topic: Option<TopicId>,
    /// Maximum number of registered topics, including host topics.
    pub max_topics: usize,
    /// Pending-message capacity of topics created on request.
    pub dynamic_topic_capacity: usize,
}

impl Default for BrokerSettings {
    fn default() -> Self {
        Self {
            first_reserved_topic: None,
            direct_topic: None,
            max_topics: usize::MAX,
            dynamic_topic_capacity: DEFAULT_DYNAMIC_TOPIC_CAPACITY,
        }
    }
}

#[derive(Default)]
pub struct Broker {
    topics: TopicRegistry,
    clients: ClientRegistry,
    settings: BrokerSettings,
    presence: Option<Presence>,
}

impl Broker {
    pub fn with_settings(settings: BrokerSettings) -> Self {
        Self {
            settings,
            ..Self::default()
        }
    }

    /// Publishes player connections and disconnections on `topic_id`.
    ///
    /// A client that subscribes to the topic first receives one connected
    /// notice for every player that is already connected.
    pub fn enable_presence(&mut self, topic_id: TopicId, encoder: Box<dyn PresenceEncoder>) {
        self.topics.register_topic(topic_id, usize::MAX);
        self.presence = Some(Presence { topic_id, encoder });
    }

    fn presence_topic(&self) -> Option<TopicId> {
        self.presence.as_ref().map(|presence| presence.topic_id)
    }

    fn is_reserved(&self, topic_id: TopicId) -> bool {
        self.settings
            .first_reserved_topic
            .is_some_and(|first| topic_id.0 >= first.0)
    }

    fn encode_presence(&self, notice: PresenceNotice<'_>) -> Option<Message> {
        let presence = self.presence.as_ref()?;
        Some(Message {
            topic_id: presence.topic_id,
            sender: None,
            wire_frame: Default::default(),
            reliability: Reliability::Reliable,
            payload: presence.encoder.encode(notice)?,
        })
    }

    fn announce(&mut self, message: Option<Message>) {
        let Some(message) = message else {
            return;
        };
        let topic_id = message.topic_id;
        if self.topics.publish(message).is_ok() {
            while let Ok(Some(_)) = self.dispatch_next_topic_message(topic_id) {}
        }
    }

    fn announce_connected(&mut self, client_id: ClientId) {
        let message = self
            .clients
            .authenticated_identity(client_id)
            .and_then(|identity| {
                self.encode_presence(PresenceNotice::Connected {
                    client_id,
                    identity,
                })
            });
        self.announce(message);
    }

    fn send_presence_snapshot(&mut self, subscriber_id: ClientId) {
        let notices: Vec<Message> = self
            .clients
            .authenticated_clients()
            .filter_map(|(client_id, identity)| {
                self.encode_presence(PresenceNotice::Connected {
                    client_id,
                    identity,
                })
            })
            .collect();
        for notice in notices {
            match self
                .clients
                .queue_message_for_client(subscriber_id, &Arc::new(notice))
            {
                Ok(()) => {}
                Err(QueueMessageError::MailboxFull(_)) => {
                    self.disconnect_with_reason(
                        subscriber_id,
                        ClientDisconnectReason::ResynchronizationRequired,
                    );
                    return;
                }
                Err(QueueMessageError::ClientNotConnected(_)) => return,
            }
        }
    }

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
        self.announce_connected(client_id);
        if self
            .presence_topic()
            .is_some_and(|topic_id| self.clients.is_subscribed(client_id, topic_id))
        {
            self.send_presence_snapshot(client_id);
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
        let was_player = self.clients.authenticated_identity(client_id).is_some();
        let Some(client) = self.clients.disconnect_with_reason(client_id, reason) else {
            return;
        };
        self.topics
            .unsubscribe_from_topics(client.id(), client.subscribed_topic_ids());
        drop(client);
        if was_player {
            let notice = self.encode_presence(PresenceNotice::Disconnected { client_id, reason });
            self.announce(notice);
        }
    }

    pub fn connect_authenticated_player(
        &mut self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
        max_pending_messages: usize,
        connection: Arc<dyn ClientConnection>,
    ) {
        if self.clients.connect_authenticated_player(
            client_id,
            identity,
            max_pending_messages,
            connection,
        ) {
            self.announce_connected(client_id);
        }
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
        mut message: Message,
    ) -> Result<(), RequestPublishError> {
        if let Err(error) = self
            .clients
            .authorize_publication_request(client_id, message.topic_id)
        {
            return Err(RequestPublishError::from_permission_error(error, message));
        }
        if self.is_reserved(message.topic_id) {
            return Err(RequestPublishError::Unauthorized { client_id, message });
        }
        message.sender = Some(client_id);
        self.publish(message).map_err(Into::into)
    }

    /// Queues a message for one connected client without going through a topic.
    ///
    /// Only services may address clients directly. A reliable message that
    /// does not fit the recipient's mailbox disconnects the recipient, exactly
    /// as a reliable topic message would.
    pub fn request_send_to_client(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        mut message: Message,
    ) -> Result<(), RequestPublishError> {
        if let Err(error) = self
            .clients
            .authorize_publication_permission_request(requester_id)
        {
            return Err(RequestPublishError::from_permission_error(error, message));
        }
        let Some(direct_topic) = self.settings.direct_topic else {
            return Err(RequestPublishError::Unauthorized {
                client_id: requester_id,
                message,
            });
        };
        if self.clients.ensure_connected(client_id).is_err() {
            return Err(RequestPublishError::ClientNotConnected { client_id, message });
        }
        message.topic_id = direct_topic;
        message.sender = Some(requester_id);
        let reliability = message.reliability;
        let queued = self
            .clients
            .queue_message_for_client(client_id, &Arc::new(message));
        if matches!(queued, Err(QueueMessageError::MailboxFull(_)))
            && reliability == Reliability::Reliable
        {
            self.disconnect_with_reason(
                client_id,
                ClientDisconnectReason::ResynchronizationRequired,
            );
        }
        Ok(())
    }

    /// Registers a topic at runtime. Returns whether the topic was new.
    pub fn request_create_topic(
        &mut self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, TopicManagementError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        if self.is_reserved(topic_id) {
            return Err(TopicManagementError::Reserved(topic_id));
        }
        if self.topics.ensure_registered(topic_id).is_ok() {
            return Ok(false);
        }
        if self.topics.len() >= self.settings.max_topics {
            return Err(TopicManagementError::TopicLimitReached);
        }
        self.topics
            .register_topic(topic_id, self.settings.dynamic_topic_capacity);
        Ok(true)
    }

    /// Removes a topic together with its subscriptions and publication grants.
    pub fn request_remove_topic(
        &mut self,
        requester_id: ClientId,
        topic_id: TopicId,
    ) -> Result<(), TopicManagementError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        if self.is_reserved(topic_id) {
            return Err(TopicManagementError::Reserved(topic_id));
        }
        let subscriber_ids = self
            .topics
            .remove_topic(topic_id)
            .ok_or(TopicManagementError::TopicNotRegistered(topic_id))?;
        for client_id in subscriber_ids {
            self.clients.remove_subscription(client_id, topic_id);
        }
        self.clients.revoke_publication_for_all(topic_id);
        Ok(())
    }

    pub fn request_grant_publication(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> Result<bool, PublicationPermissionError> {
        self.clients
            .authorize_publication_permission_request(requester_id)?;
        if self.is_reserved(topic_id) {
            return Err(PublicationPermissionError::Unauthorized(requester_id));
        }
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
            if self.presence_topic() == Some(topic_id) {
                self.send_presence_snapshot(client_id);
            }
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
        if self.presence_topic() == Some(topic_id)
            && self.clients.role(client_id) != Some(ClientRole::Service)
        {
            return Err(SubscriptionError::Unauthorized(requester_id));
        }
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
