pub mod application;
pub mod domain;
pub mod infrastructure;

pub use domain::broker::Broker;
pub use infrastructure::tokio_broker::{BrokerHandle, BrokerJoinError, RunningBroker};
use std::num::NonZeroUsize;

pub fn start(command_capacity: NonZeroUsize) -> RunningBroker {
    RunningBroker::start(Broker::default(), command_capacity)
}
