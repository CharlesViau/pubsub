use crate::schema::{ClientId, TopicId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationPermission {
    pub client_id: ClientId,
    pub topic_id: TopicId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicationPermissionRejection {
    TopicNotRegistered,
    Unauthorized,
    ClientNotConnected,
    BrokerBusy,
}
