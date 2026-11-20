use crate::domain::topic::TopicId;

#[derive(Debug)]
pub struct Message {
    pub topic_id: TopicId,
    pub payload: Vec<u8>,
}
