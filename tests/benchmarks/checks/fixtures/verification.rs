use crate::traffic_profile::TrafficProfile;
use crate::verification::SequenceTracker;
use communication::TopicId;

pub const FIRST_PUBLISHER: u64 = 0;
pub const OTHER_PUBLISHER_ON_SAME_TOPIC: u64 = 2;
pub const PUBLISHER_ON_ANOTHER_TOPIC: u64 = 1;
pub const UNKNOWN_PUBLISHER_ON_SAME_TOPIC: u64 = 4;
pub const UNKNOWN_PUBLISHER_ON_ANOTHER_TOPIC: u64 = 5;
pub const FIRST_SEQUENCE: u64 = 0;
pub const NEXT_SEQUENCE: u64 = 1;
pub const SUBSCRIBED_TOPIC: TopicId = TopicId(1);
pub const ANOTHER_TOPIC: TopicId = TopicId(2);
const PLANNED_SEQUENCES: u64 = 10;

pub fn a_tracker() -> SequenceTracker {
    SequenceTracker::new(
        4,
        2,
        SUBSCRIBED_TOPIC,
        TrafficProfile::default(),
        PLANNED_SEQUENCES,
    )
}

pub fn a_three_topic_tracker(topic: TopicId) -> SequenceTracker {
    SequenceTracker::new(6, 3, topic, TrafficProfile::default(), PLANNED_SEQUENCES)
}
