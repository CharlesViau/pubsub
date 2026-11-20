use pubsub::topic::{Topic, TopicId};

pub fn a_topic() -> Topic {
    Topic::default()
}

pub fn a_topic_id() -> TopicId {
    TopicId(1)
}

pub fn another_topic_id() -> TopicId {
    TopicId(2)
}