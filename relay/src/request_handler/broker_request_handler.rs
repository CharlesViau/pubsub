use super::{HandleRequestError, publication, publication_permissions, subscription};
use broker::{
    ClientId, DispatchReport, PublicationPermissionManager, PublicationRequester,
    SubscriptionManager, TopicId,
};
use communication::{
    Publication, PublicationPermissionRejection, PublishRejection, RequestHandler,
    SubscriptionRejection,
};

pub struct BrokerRequestHandler<Publisher, Subscriptions, Permissions = Subscriptions> {
    publisher: Publisher,
    subscriptions: Subscriptions,
    permissions: Permissions,
    client_id: ClientId,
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
        }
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
        let result = self
            .publisher
            .request_publish(self.client_id, publication::into_message(request))
            .await;
        publication::response(result)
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
}
