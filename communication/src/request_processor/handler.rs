use super::RequestProcessingError;
use crate::{
    ClientId, Publication, PublicationPermissionRejection, PublishRejection, SubscriptionRejection,
    TopicId,
};
use std::future::Future;

pub trait RequestHandler: Send + Sync {
    type PublicationOutput;
    type Error: From<RequestProcessingError>;

    fn publish(
        &self,
        publication: Publication<'_>,
    ) -> impl Future<Output = Result<Result<Self::PublicationOutput, PublishRejection>, Self::Error>>
    + Send;

    fn subscribe(
        &self,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), SubscriptionRejection>, Self::Error>> + Send;

    fn unsubscribe(
        &self,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), SubscriptionRejection>, Self::Error>> + Send;

    fn subscribe_client(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), SubscriptionRejection>, Self::Error>> + Send;

    fn unsubscribe_client(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), SubscriptionRejection>, Self::Error>> + Send;

    fn grant_publication(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), PublicationPermissionRejection>, Self::Error>> + Send;

    fn revoke_publication(
        &self,
        client_id: ClientId,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), PublicationPermissionRejection>, Self::Error>> + Send;
}
