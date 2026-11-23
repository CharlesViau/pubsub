use communication::TopicId;

pub(crate) fn round_robin_topic(index: usize, topic_count: usize) -> TopicId {
    TopicId((index % topic_count + 1) as u32)
}
