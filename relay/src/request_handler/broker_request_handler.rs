use super::rate_limit::PublishBudget;
use super::{
    HandleRequestError, PublishRateLimit, SessionRefresher, publication, publication_permissions,
    subscription, topics,
};
use crate::metrics::RelayMetrics;
use broker::{
    ClientId, DirectMessenger, DispatchReport, PublicationPermissionManager, PublicationRequester,
    Reliability, SubscriptionManager, TopicId, TopicManager,
};
use communication::{
    AuthenticationRejection, Credentials, DirectMessage, Publication,
    PublicationPermissionRejection, PublishRejection, RequestHandler, SubscriptionRejection,
    TopicRejection,
};
use std::sync::Arc;

/// Answers one client's requests by calling the broker through its ports.
///
/// Each port is a trait owned by the broker's application layer, so this
/// handler never depends on how the broker is run.
pub struct BrokerRequestHandler<
    Publisher,
    Subscriptions,
    Permissions = Subscriptions,
    Topics = Subscriptions,
    Messenger = Subscriptions,
> {
    publisher: Publisher,
    subscriptions: Subscriptions,
    permissions: Permissions,
    topics: Topics,
    messenger: Messenger,
    client_id: ClientId,
    session: Option<SessionRefresher>,
    publish_budget: Option<PublishBudget>,
    metrics: Option<Arc<RelayMetrics>>,
}

impl<Publisher, Subscriptions, Permissions, Topics, Messenger>
    BrokerRequestHandler<Publisher, Subscriptions, Permissions, Topics, Messenger>
{
    pub fn new(
        publisher: Publisher,
        subscriptions: Subscriptions,
        permissions: Permissions,
        topics: Topics,
        messenger: Messenger,
        client_id: ClientId,
    ) -> Self {
        Self {
            publisher,
            subscriptions,
            permissions,
            topics,
            messenger,
            client_id,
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
                    .filter(|report| report.message.reliability == Reliability::Unreliable)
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
> RequestHandler
    for BrokerRequestHandler<Publisher, Subscriptions, Permissions, Topics, Messenger>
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
        let result = self
            .publisher
            .request_publish(
                self.client_id,
                publication::into_message(self.client_id, request),
            )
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
            .permissions
            .revoke_publication(self.client_id, ClientId(client_id.0), TopicId(topic_id.0))
            .await;
        publication_permissions::response(result)
    }

    async fn send_to_client(
        &self,
        message: DirectMessage<'_>,
    ) -> Result<Result<(), PublishRejection>, Self::Error> {
        let result = self
            .messenger
            .send_to_client(
                self.client_id,
                ClientId(message.client_id.0),
                publication::into_direct_message(self.client_id, message),
            )
            .await;
        publication::direct_response(result)
    }

    async fn create_topic(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), TopicRejection>, Self::Error> {
        let result = self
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
            .topics
            .remove_topic(self.client_id, TopicId(topic_id.0))
            .await;
        topics::response(result)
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
