use ::broker::TopicId;

pub fn capacity_for_no_messages() -> usize {
    0
}

pub fn capacity_for_one_message() -> usize {
    1
}

pub fn capacity_for_two_messages() -> usize {
    2
}

pub fn a_topic_id() -> TopicId {
    TopicId(1)
}

pub fn another_topic_id() -> TopicId {
    TopicId(2)
}
