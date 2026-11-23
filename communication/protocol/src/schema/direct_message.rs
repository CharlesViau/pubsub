use crate::schema::{ClientId, Reliability};
use serde::{Deserialize, Serialize};

/// A message a service addresses to one connected client instead of a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectMessage<'a> {
    pub client_id: ClientId,
    pub reliability: Reliability,
    #[serde(borrow, with = "serde_bytes")]
    pub payload: &'a [u8],
}
