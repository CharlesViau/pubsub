use super::rate_limit::PublishBudget;
use super::{
    HandleRequestError, PublishRateLimit, SessionRefresher, publication, publication_permissions,
    subscription, topics,
};
use crate::metrics::{RelayMetrics, count};
use broker::commands::{RequestCreateTopic, RequestRemoveTopic, RequestSendToClient};
use broker::{
    BrokerHandle, ClientId, DispatchReport, PublicationPermissionManager, PublicationRequester,
    SubscriptionManager, TopicId,
};
use communication::{
    AuthenticationRejection, Credentials, DirectMessage, Publication,
    PublicationPermissionRejection, PublishRejection, RequestHandler, RequestProcessingError,
    SubscriptionRejection, TopicRejection,
};
use std::sync::Arc;

pub struct BrokerRequestHandler<Publisher, Subscriptions, Permissions = Subscriptions> {
    publisher: Publisher,
    subscriptions: Subscriptions,
    permissions: Permissions,
    client_id: ClientId,
    control: Option<BrokerHandle>,
    session: Option<SessionRefresher>,
    publish_budget: Option<PublishBudget>,
    metrics: Option<Arc<RelayMetrics>>,
}

impl<Publisher, Subscriptions, Permissions>
    BrokerRequestHandler<Publisher, Subscriptions, Permissions>
{
    pub fn new(
        publisher: Publisher,
        subscriptions: Subscriptions,
        permissions: Permissions,
        client_id: ClientId,
    ) -> Self {
        Self {
            publisher,
            subscriptions,
            permissions,
            client_id,
            control: None,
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

    /// Enables topic management and direct messages through `broker`.
    pub fn with_control(mut self, broker: BrokerHandle) -> Self {
        self.control = Some(broker);
        self
    }

    /// Enables in-band token refresh for an authenticated player session.
    pub fn with_session(mut self, session: SessionRefresher) -> Self {
        self.session = Some(session);
        self
    }

    fn control(&self) -> Result<&BrokerHandle, HandleRequestError> {
        self.control
            .as_ref()
            .ok_or_else(|| RequestProcessingError::UnexpectedRequest.into())
    }
}

impl<
    Publisher: PublicationRequester,
    Subscriptions: SubscriptionManager,
    Permissions: PublicationPermissionManager,
> RequestHandler for BrokerRequestHandler<Publisher, Subscriptions, Permissions>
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
                count(&metrics.publications_rate_limited);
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
        if let (Ok(Err(PublishRejection::BrokerBusy)), Some(metrics)) = (&response, &self.metrics) {
            count(&metrics.publications_rejected_busy);
        }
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
        let command = RequestSendToClient {
            requester_id: self.client_id,
            client_id: ClientId(message.client_id.0),
            message: publication::into_direct_message(self.client_id, message),
        };
        publication::direct_response(self.control()?.try_request(command).await)
    }

    async fn create_topic(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), TopicRejection>, Self::Error> {
        let command = RequestCreateTopic {
            requester_id: self.client_id,
            topic_id: TopicId(topic_id.0),
        };
        topics::response(self.control()?.try_request(command).await)
    }

    async fn remove_topic(
        &self,
        topic_id: communication::TopicId,
    ) -> Result<Result<(), TopicRejection>, Self::Error> {
        let command = RequestRemoveTopic {
            requester_id: self.client_id,
            topic_id: TopicId(topic_id.0),
        };
        topics::response(self.control()?.try_request(command).await)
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
