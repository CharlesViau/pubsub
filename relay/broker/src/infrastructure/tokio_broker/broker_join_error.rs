use tokio::task::JoinError;

#[derive(Debug, thiserror::Error)]
pub enum BrokerJoinError {
    #[error("broker task has already been joined")]
    AlreadyJoined,
    #[error(transparent)]
    Task(#[from] JoinError),
}
