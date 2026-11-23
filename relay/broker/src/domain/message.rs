use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

#[derive(Debug)]
pub struct Message {
    pub topic_id: TopicId,
    /// Connection that published the message; `None` when the broker itself
    /// originated it. Requests always overwrite this with the requester.
    pub sender: Option<ClientId>,
    pub reliability: Reliability,
    pub payload: Vec<u8>,
}
