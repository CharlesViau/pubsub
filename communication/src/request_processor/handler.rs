use super::RequestProcessingError;
use crate::{
    AuthenticationRejection, ClientId, Credentials, DirectMessage, DisconnectRejection,
    Publication, PublicationPermissionRejection, PublishRejection, SubscriptionRejection, TopicId,
    TopicRejection,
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

    /// Delivers a message to one client. Handlers that do not route direct
    /// messages keep the default, which treats the request as unsupported.
    fn send_to_client(
        &self,
        message: DirectMessage<'_>,
    ) -> impl Future<Output = Result<Result<(), PublishRejection>, Self::Error>> + Send {
        let _ = message;
        async { Err(RequestProcessingError::UnexpectedRequest.into()) }
    }

    fn create_topic(
        &self,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), TopicRejection>, Self::Error>> + Send {
        let _ = topic_id;
        async { Err(RequestProcessingError::UnexpectedRequest.into()) }
    }

    fn remove_topic(
        &self,
        topic_id: TopicId,
    ) -> impl Future<Output = Result<Result<(), TopicRejection>, Self::Error>> + Send {
        let _ = topic_id;
        async { Err(RequestProcessingError::UnexpectedRequest.into()) }
    }

    /// Disconnects another client at this client's request.
    fn disconnect_client(
        &self,
        client_id: ClientId,
    ) -> impl Future<Output = Result<Result<(), DisconnectRejection>, Self::Error>> + Send {
        let _ = client_id;
        async { Err(RequestProcessingError::UnexpectedRequest.into()) }
    }

    /// Renews an established session with a fresh access token.
    fn refresh_authentication(
        &self,
        credentials: Credentials<'_>,
    ) -> impl Future<Output = Result<Result<ClientId, AuthenticationRejection>, Self::Error>> + Send
    {
        let _ = credentials;
        async { Err(RequestProcessingError::UnexpectedRequest.into()) }
    }
}
