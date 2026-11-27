use std::fmt;

use super::TopicLookupError;
use crate::domain::message::Message;

#[derive(Debug)]
pub enum PublishError {
    TopicNotRegistered(Message),
    TopicQueueFull(Message),
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TopicNotRegistered(message) => {
                let cause = TopicLookupError::TopicNotRegistered(message.topic_id());
                fmt::Display::fmt(&cause, f)
            }
            Self::TopicQueueFull(message) => {
                write!(
                    f,
                    "topic {} has a full publication queue",
                    message.topic_id().0
                )
            }
        }
    }
}

impl std::error::Error for PublishError {}
