use crate::domain::topic::TopicId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

#[derive(Debug)]
pub struct Message {
    pub topic_id: TopicId,
    pub reliability: Reliability,
    pub payload: Vec<u8>,
}
