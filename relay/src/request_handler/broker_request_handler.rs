use super::rate_limit::PublishBudget;
use super::{
    DeliveryEncoder, HandleRequestError, PublishRateLimit, SessionRefresher, disconnections,
    publication, publication_permissions, subscription, topics,
};
use crate::metrics::RelayMetrics;
use broker::{
    ClientDisconnector, ClientId, DirectMessenger, DispatchReport, Message,
    PublicationPermissionManager, PublicationRequester, Reliability, SubscriptionManager, TopicId,
    TopicManager,
};
use communication::{
    AuthenticationRejection, Credentials, DirectMessage, DisconnectRejection, Publication,
    PublicationPermissionRejection, PublishRejection, RequestHandler, SubscriptionRejection,
    TopicRejection,
};
use std::sync::Arc;

/// The broker operations a request handler calls, one port per concern.
///
/// Each port is a trait owned by the broker's application layer and has its
/// own type here, so a test can replace exactly one of them.
pub struct BrokerPorts<
    Publisher,
    Subscriptions,
    Permissions = Subscriptions,
    Topics = Subscriptions,
    Messenger = Subscriptions,
    Disconnector = Subscriptions,
> {
    pub publisher: Publisher,
    pub subscriptions: Subscriptions,
    pub permissions: Permissions,
    pub topics: Topics,
    pub messenger: Messenger,
    pub disconnector: Disconnector,
}

impl<Publisher, Broker: Clone> BrokerPorts<Publisher, Broker> {
    /// Publishes through `publisher` and asks `broker` for everything else.
    pub fn new(publisher: Publisher, broker: Broker) -> Self {
        Self {
            publisher,
            subscriptions: broker.clone(),
            permissions: broker.clone(),
            topics: broker.clone(),
            messenger: broker.clone(),
            disconnector: broker,
        }
    }
}

/// Answers one client's requests by calling the broker through its ports,
/// so this handler never depends on how the broker is run.
pub struct BrokerRequestHandler<
    Publisher,
    Subscriptions,
    Permissions = Subscriptions,
    Topics = Subscriptions,
    Messenger = Subscriptions,
    Disconnector = Subscriptions,
> {
    ports: BrokerPorts<Publisher, Subscriptions, Permissions, Topics, Messenger, Disconnector>,
    client_id: ClientId,
    deliveries: Arc<DeliveryEncoder>,
    session: Option<SessionRefresher>,
    publish_budget: Option<PublishBudget>,
    metrics: Option<Arc<RelayMetrics>>,
}

impl<Publisher, Subscriptions, Permissions, Topics, Messenger, Disconnector>
    BrokerRequestHandler<Publisher, Subscriptions, Permissions, Topics, Messenger, Disconnector>
{
    /// `deliveries` must be the encoder the recipients' connections send
    /// with, so that a publication admitted here is one they can deliver.
    pub fn new(
        ports: BrokerPorts<Publisher, Subscriptions, Permissions, Topics, Messenger, Disconnector>,
        client_id: ClientId,
        deliveries: Arc<DeliveryEncoder>,
    ) -> Self {
        Self {
            ports,
            client_id,
            deliveries,
            session: None,
            publish_budget: None,
            metrics: None,
        }
    }

    /// Counts rejected publications in `metrics`.
    pub fn with_metrics(mut self, metrics: Arc<RelayMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Rejects publications beyond `limit` instead of forwarding them.
    pub fn with_publish_rate(mut self, limit: PublishRateLimit) -> Self {
        self.publish_budget = Some(PublishBudget::new(limit));
        self
    }

    /// Enables in-band token refresh for an authenticated player session.
    pub fn with_session(mut self, session: SessionRefresher) -> Self {
        self.session = Some(session);
        self
    }

    /// Encodes the delivery of `message` now, while its publisher can still
    /// be told that it is too large.
    ///
    /// The relay adds the sender in front of the payload, so a publication
    /// that fits in a frame can make a delivery that does not. Found only
    /// when sending, that failure would end the connection of every
    /// recipient. The bytes encoded here are the ones recipients are sent,
    /// so nothing is encoded twice.
    fn can_be_delivered(&self, message: &Message) -> bool {
        let deliverable = self.deliveries.frame_of(message).is_ok();
        if !deliverable && let Some(metrics) = &self.metrics {
            metrics.publication_too_large();
        }
        deliverable
    }

    /// Records publications that were turned away, and unreliable messages
    /// that a recipient's full mailbox could not take.
    fn count_publication(
        &self,
        response: &Result<Result<Vec<DispatchReport>, PublishRejection>, HandleRequestError>,
    ) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        match response {
            Ok(Err(PublishRejection::BrokerBusy)) => metrics.publication_rejected_busy(),
            Ok(Ok(reports)) => {
                let overflows: usize = reports
                    .iter()
                    .filter(|report| report.message.reliability() == Reliability::Unreliable)
                    .map(|report| report.full_client_ids.len())
                    .sum();
                if overflows != 0 {
                    metrics.unreliable_mailbox_overflowed(overflows);
                }
            }
            _ => {}
        }
    }
}

impl<
    Publisher: PublicationRequester,
    Subscriptions: SubscriptionManager,
    Permissions: PublicationPermissionManager,
    Topics: TopicManager,
    Messenger: DirectMessenger,
    Disconnector: ClientDisconnector,
> RequestHandler
    for BrokerRequestHandler<Publisher, Subscriptions, Permissions, Topics, Messenger, Disconnector>
{
    type PublicationOutput = Vec<DispatchReport>;
    type Error = HandleRequestError;

    async fn publish(
        &self,
        request: Publication<'_>,
    ) -> Result<Result<Self::PublicationOutput, PublishRejection>, Self::Error> {
        if self
            .publish_budget
            .as_ref()
            .is_some_and(|budget| !budget.try_spend())
        {
            if let Some(metrics) = &self.metrics {
                metrics.publication_rate_limited();
            }
            return Ok(Err(PublishRejection::RateLimited));
        }
        let message = publication::into_message(self.client_id, request);
        if !self.can_be_delivered(&message) {
            return Ok(Err(PublishRejection::TooLarge));
        }
        let result = self
            .ports
            .publisher
            .request_publish(self.client_id, message)
            .await;
        let response = publication::response(result);
        self.count_publication(&response);
        response
    }

    async fn subscribe(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        let result = self
            .ports
            .subscriptions
            .subscribe(self.client_id, TopicId(topic_id.0))
            .await;
        subscription::response(result)
    }

    async fn unsubscribe(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        let result = self
            .ports
            .subscriptions
            .unsubscribe(self.client_id, TopicId(topic_id.0))
            .await;
        subscription::response(result)
    }

    async fn subscribe_client(
        &self,
        client_id: communication::ClientId,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        let result = self
            .ports
            .subscriptions
            .subscribe_client(self.client_id, ClientId(client_id.0), TopicId(topic_id.0))
            .await;
        subscription::response(result)
    }

    async fn unsubscribe_client(
        &self,
        client_id: communication::ClientId,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        let result = self
            .ports
            .subscriptions
            .unsubscribe_client(self.client_id, ClientId(client_id.0), TopicId(topic_id.0))
            .await;
        subscription::response(result)
    }

    async fn grant_publication(
        &self,
        client_id: communication::ClientId,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), PublicationPermissionRejection>, Self::Error> {
        let result = self
            .ports
            .permissions
            .grant_publication(self.client_id, ClientId(client_id.0), TopicId(topic_id.0))
            .await;
        publication_permissions::response(result)
    }

    async fn revoke_publication(
        &self,
        client_id: communication::ClientId,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), PublicationPermissionRejection>, Self::Error> {
        let result = self
            .ports
            .permissions
            .revoke_publication(self.client_id, ClientId(client_id.0), TopicId(topic_id.0))
            .await;
        publication_permissions::response(result)
    }

    async fn send_to_client(
        &self,
        message: DirectMessage<'_>,
    ) -> Result<Result<(), PublishRejection>, Self::Error> {
        let recipient = ClientId(message.client_id.0);
        let message = publication::into_direct_message(self.client_id, message);
        if !self.can_be_delivered(&message) {
            return Ok(Err(PublishRejection::TooLarge));
        }
        let result = self
            .ports
            .messenger
            .send_to_client(self.client_id, recipient, message)
            .await;
        publication::direct_response(result)
    }

    async fn create_topic(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), TopicRejection>, Self::Error> {
        let result = self
            .ports
            .topics
            .create_topic(self.client_id, TopicId(topic_id.0))
            .await;
        topics::response(result)
    }

    async fn remove_topic(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), TopicRejection>, Self::Error> {
        let result = self
            .ports
            .topics
            .remove_topic(self.client_id, TopicId(topic_id.0))
            .await;
        topics::response(result)
    }

    async fn disconnect_client(
        &self,
        client_id: communication::ClientId,
    ) -> Result<Result<(), DisconnectRejection>, Self::Error> {
        let result = self
            .ports
            .disconnector
            .disconnect_client(self.client_id, ClientId(client_id.0))
            .await;
        disconnections::response(result)
    }

    async fn refresh_authentication(
        &self,
        credentials: Credentials<'_>,
    ) -> Result<Result<communication::ClientId, AuthenticationRejection>, Self::Error> {
        let Some(session) = &self.session else {
            return Ok(Err(AuthenticationRejection::Unavailable));
        };
        Ok(session
            .refresh(credentials.access_token())
            .await
            .map(|()| communication::ClientId(self.client_id.0)))
    }
}
