use std::fmt;

use crate::domain::topic::TopicId;

#[derive(Debug, PartialEq, Eq)]
pub enum TopicLookupError {
    TopicNotRegistered(TopicId),
}

impl fmt::Display for TopicLookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TopicNotRegistered(topic_id) => {
                write!(f, "topic {} is not registered", topic_id.0)
            }
        }
    }
}

impl std::error::Error for TopicLookupError {}
