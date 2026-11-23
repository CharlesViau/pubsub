use super::RelayId;

/// The relay was lost, or the group never had a relay with this number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("relay {0:?} is not connected")]
pub struct RelayNotConnected(pub RelayId);

/// Why an operation addressed to every relay did not fully succeed.
#[derive(Debug, thiserror::Error)]
pub enum RelayGroupError<E> {
    #[error("no relay of the group is connected")]
    NoRelayConnected,
    /// The operation took effect on every connected relay not listed here.
    #[error("the operation failed on {} relay(s) of the group", .0.len())]
    Failed(Vec<RelayFailure<E>>),
}

/// What one relay answered to an operation addressed to every relay.
#[derive(Debug)]
pub struct RelayFailure<E> {
    pub relay: RelayId,
    pub error: E,
}
