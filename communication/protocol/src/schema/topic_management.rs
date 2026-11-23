use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopicRejection {
    Unauthorized,
    ClientNotConnected,
    BrokerBusy,
    Reserved,
    TopicLimitReached,
    TopicNotRegistered,
}
