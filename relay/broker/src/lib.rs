mod application;
mod domain;
mod infrastructure;

pub use application::broker_task::command as commands;
pub use application::broker_task::{BrokerCommand, BrokerTask, CommandInbox, ExecutableCommand};
pub use application::direct_messages::{DirectMessageResult, DirectMessenger};
pub use application::disconnections::{
    ClientDisconnectionResult, ClientDisconnector, DisconnectionSubmissionError,
};
pub use application::identity_refresh::{
    ClientIdentityRefresher, IdentityRefreshFuture, IdentityRefreshResult,
    IdentityRefreshSubmissionError,
};
pub use application::publication_permissions::{
    PermissionSubmissionError, PublicationPermissionManager, PublicationPermissionResult,
};
pub use application::publisher::{
    MessagePublisher, PublicationRequester, PublishResult, PublishSubmissionError,
    RequestPublishResult,
};
pub use application::subscriptions::{
    SubscriptionManager, SubscriptionResult, SubscriptionSubmissionError,
};
pub use application::topics::{
    TopicCreationResult, TopicManager, TopicRemovalResult, TopicSubmissionError,
};
pub use domain::broker::{Broker, BrokerSettings};
pub use domain::client::{
    Client, ClientConnection, ClientDisconnectReason, ClientId, ClientRole, ClientTraffic,
    DeliveryBatch, DeliveryBatchError, DeliveryQueue, DeliveryReceipt, InvalidDeliveryReceipt,
    QueueDeliveryError,
};
pub use domain::client_disconnection_error::ClientDisconnectionError;
pub use domain::client_registry::{ClientNotConnected, DispatchReport, QueueMessageError};
pub use domain::identity_refresh_error::IdentityRefreshError;
pub use domain::message::{Message, MessageEncoder, Reliability};
pub use domain::presence::{PresenceEncoder, PresenceNotice};
pub use domain::publication_errors::{PublicationPermissionError, RequestPublishError};
pub use domain::subscription_error::SubscriptionError;
pub use domain::topic::TopicId;
pub use domain::topic_management_error::TopicManagementError;
pub use domain::topic_registry::error::{
    PublishError, SubscribeError, TakeNextMessageError, TopicLookupError,
};
pub use infrastructure::tokio_broker::{
    BrokerHandle, BrokerJoinError, BrokerRequestError, RunningBroker, TokioCommandInbox, channel,
};
use std::num::NonZeroUsize;

pub fn start(command_capacity: NonZeroUsize) -> RunningBroker {
    RunningBroker::start(Broker::default(), command_capacity)
}

#[cfg(test)]
extern crate self as broker;

#[cfg(test)]
#[path = "../tests/mod.rs"]
mod tests;

#[cfg(test)]
use tests::fixtures;
