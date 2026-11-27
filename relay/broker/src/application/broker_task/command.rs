use crate::Broker;
use crate::application::publication_permissions::PublicationPermissionResult;
use crate::application::publisher::RequestPublishResult;
use crate::domain::client::{Client, ClientConnection, ClientId, ClientRole};
use crate::domain::client_disconnection_error::ClientDisconnectionError;
use crate::domain::client_registry::{ClientNotConnected, DispatchReport};
use crate::domain::identity_refresh_error::IdentityRefreshError;
use crate::domain::message::Message;
use crate::domain::publication_errors::RequestPublishError;
use crate::domain::subscription_error::SubscriptionError;
use crate::domain::topic::TopicId;
use crate::domain::topic_management_error::TopicManagementError;
use crate::domain::topic_registry::error::{PublishError, TopicLookupError};
use authentication::AuthenticatedIdentity;
use std::fmt;
use std::sync::Arc;

pub trait BrokerCommand: Send + 'static {
    type Output: Send + 'static;

    fn execute(self, broker: &mut Broker) -> Self::Output;
}

pub struct ConnectClient {
    pub client: Client,
}

impl fmt::Debug for ConnectClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectClient")
            .field("client_id", &self.client.id())
            .finish_non_exhaustive()
    }
}

impl BrokerCommand for ConnectClient {
    type Output = bool;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.register_client(self.client)
    }
}

#[derive(Debug)]
pub struct CaptureClientConnections;

impl BrokerCommand for CaptureClientConnections {
    type Output = Vec<Arc<dyn ClientConnection>>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.client_connections()
    }
}

#[derive(Debug)]
pub struct RegisterTopic {
    pub topic_id: TopicId,
    pub max_pending_messages: usize,
}

impl BrokerCommand for RegisterTopic {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.register_topic(self.topic_id, self.max_pending_messages);
    }
}

pub struct Connect {
    pub client_id: ClientId,
    pub role: ClientRole,
    pub max_pending_messages: usize,
    pub connection: Arc<dyn ClientConnection>,
}

impl fmt::Debug for Connect {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Connect")
            .field("client_id", &self.client_id)
            .field("role", &self.role)
            .field("max_pending_messages", &self.max_pending_messages)
            .finish_non_exhaustive()
    }
}

impl BrokerCommand for Connect {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.connect_with_role(
            self.client_id,
            self.role,
            self.max_pending_messages,
            self.connection,
        );
    }
}

pub struct ConnectAuthenticatedPlayer {
    pub client_id: ClientId,
    pub identity: AuthenticatedIdentity,
    pub max_pending_messages: usize,
    pub connection: Arc<dyn ClientConnection>,
}

impl fmt::Debug for ConnectAuthenticatedPlayer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectAuthenticatedPlayer")
            .field("client_id", &self.client_id)
            .field("max_pending_messages", &self.max_pending_messages)
            .finish_non_exhaustive()
    }
}

impl BrokerCommand for ConnectAuthenticatedPlayer {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.connect_authenticated_player(
            self.client_id,
            self.identity,
            self.max_pending_messages,
            self.connection,
        );
    }
}

pub struct RefreshClientIdentity {
    pub client_id: ClientId,
    pub identity: AuthenticatedIdentity,
}

impl fmt::Debug for RefreshClientIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RefreshClientIdentity")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl BrokerCommand for RefreshClientIdentity {
    type Output = Result<(), IdentityRefreshError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.refresh_client_identity(self.client_id, self.identity)
    }
}

#[derive(Debug)]
pub struct Disconnect {
    pub client_id: ClientId,
}

impl BrokerCommand for Disconnect {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        broker.disconnect(self.client_id);
    }
}

#[derive(Debug)]
pub struct Publish {
    pub message: Message,
}

impl BrokerCommand for Publish {
    type Output = Result<Vec<DispatchReport>, PublishError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        let topic_id = self.message.topic_id();
        broker.publish(self.message)?;
        Ok(dispatch_pending_topic_messages(broker, topic_id))
    }
}

#[derive(Debug)]
pub struct RequestPublish {
    pub client_id: ClientId,
    pub message: Message,
}

impl BrokerCommand for RequestPublish {
    type Output = RequestPublishResult;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        let topic_id = self.message.topic_id();
        broker.request_publish(self.client_id, self.message)?;
        Ok(dispatch_pending_topic_messages(broker, topic_id))
    }
}

/// Sends a message from a service to one connected client.
#[derive(Debug)]
pub struct RequestSendToClient {
    pub requester_id: ClientId,
    pub client_id: ClientId,
    pub message: Message,
}

impl BrokerCommand for RequestSendToClient {
    type Output = Result<(), RequestPublishError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_send_to_client(self.requester_id, self.client_id, self.message)
    }
}

#[derive(Debug)]
pub struct RequestDisconnectClient {
    pub requester_id: ClientId,
    pub client_id: ClientId,
}

impl BrokerCommand for RequestDisconnectClient {
    type Output = Result<(), ClientDisconnectionError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_disconnect_client(self.requester_id, self.client_id)
    }
}

#[derive(Debug)]
pub struct RequestCreateTopic {
    pub requester_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestCreateTopic {
    type Output = Result<bool, TopicManagementError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_create_topic(self.requester_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestRemoveTopic {
    pub requester_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestRemoveTopic {
    type Output = Result<(), TopicManagementError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_remove_topic(self.requester_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestGrantPublication {
    pub requester_id: ClientId,
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestGrantPublication {
    type Output = PublicationPermissionResult;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_grant_publication(self.requester_id, self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestRevokePublication {
    pub requester_id: ClientId,
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestRevokePublication {
    type Output = PublicationPermissionResult;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_revoke_publication(self.requester_id, self.client_id, self.topic_id)
    }
}

fn dispatch_pending_topic_messages(broker: &mut Broker, topic_id: TopicId) -> Vec<DispatchReport> {
    let mut reports = Vec::new();
    while let Some(report) = broker
        .dispatch_next_topic_message(topic_id)
        .expect("a successfully published topic remains registered")
    {
        reports.push(report);
    }
    reports
}

#[derive(Debug)]
pub struct Subscribe {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for Subscribe {
    type Output = Result<bool, TopicLookupError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.subscribe(self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct Unsubscribe {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for Unsubscribe {
    type Output = Result<bool, TopicLookupError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.unsubscribe(self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestSubscribe {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestSubscribe {
    type Output = Result<bool, SubscriptionError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_subscribe(self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestUnsubscribe {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestUnsubscribe {
    type Output = Result<bool, SubscriptionError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_unsubscribe(self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestSubscribeClient {
    pub requester_id: ClientId,
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestSubscribeClient {
    type Output = Result<bool, SubscriptionError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_subscribe_client(self.requester_id, self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct RequestUnsubscribeClient {
    pub requester_id: ClientId,
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

impl BrokerCommand for RequestUnsubscribeClient {
    type Output = Result<bool, SubscriptionError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.request_unsubscribe_client(self.requester_id, self.client_id, self.topic_id)
    }
}

#[derive(Debug)]
pub struct DispatchNextTopicMessage {
    pub topic_id: TopicId,
}

impl BrokerCommand for DispatchNextTopicMessage {
    type Output = Result<Option<DispatchReport>, TopicLookupError>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.dispatch_next_topic_message(self.topic_id)
    }
}

#[derive(Debug)]
pub struct TakeNextMessageForClient {
    pub client_id: ClientId,
}

impl BrokerCommand for TakeNextMessageForClient {
    type Output = Result<Option<Arc<Message>>, ClientNotConnected>;

    fn execute(self, broker: &mut Broker) -> Self::Output {
        broker.take_next_message_for_client(self.client_id)
    }
}
