#[path = "fixtures/verification.rs"]
mod fixtures;

use communication::{Reliability, TopicId};
use fixtures::*;

#[test]
fn interleaved_publishers_preserve_their_individual_sequences() {
    let mut tracker = a_tracker();

    let observed = [
        tracker.observe(
            FIRST_PUBLISHER,
            FIRST_SEQUENCE,
            SUBSCRIBED_TOPIC,
            Reliability::Reliable,
        ),
        tracker.observe(
            OTHER_PUBLISHER_ON_SAME_TOPIC,
            FIRST_SEQUENCE,
            SUBSCRIBED_TOPIC,
            Reliability::Reliable,
        ),
        tracker.observe(
            FIRST_PUBLISHER,
            NEXT_SEQUENCE,
            SUBSCRIBED_TOPIC,
            Reliability::Reliable,
        ),
    ];

    assert!(observed.iter().all(Result::is_ok));
    assert_eq!(tracker.received(), [2, 0, 1, 0]);
}

#[test]
fn a_duplicate_is_reported() {
    let mut tracker = a_tracker();
    tracker
        .observe(
            FIRST_PUBLISHER,
            FIRST_SEQUENCE,
            SUBSCRIBED_TOPIC,
            Reliability::Reliable,
        )
        .unwrap();

    let duplicate = tracker.observe(
        FIRST_PUBLISHER,
        FIRST_SEQUENCE,
        SUBSCRIBED_TOPIC,
        Reliability::Reliable,
    );

    assert!(duplicate.is_err());
}

#[test]
fn a_gap_is_reported() {
    let mut tracker = a_tracker();

    let gap = tracker.observe(
        FIRST_PUBLISHER,
        NEXT_SEQUENCE,
        SUBSCRIBED_TOPIC,
        Reliability::Reliable,
    );

    assert!(gap.is_err());
}

#[test]
fn a_publication_from_an_unsubscribed_topic_is_reported() {
    let mut tracker = a_tracker();

    let wrong_topic = tracker.observe(
        FIRST_PUBLISHER,
        FIRST_SEQUENCE,
        ANOTHER_TOPIC,
        Reliability::Reliable,
    );

    assert!(wrong_topic.is_err());
}

#[test]
fn an_unknown_publisher_is_reported() {
    let mut tracker = a_tracker();

    let unknown = tracker.observe(
        UNKNOWN_PUBLISHER_ON_SAME_TOPIC,
        FIRST_SEQUENCE,
        SUBSCRIBED_TOPIC,
        Reliability::Reliable,
    );

    assert_eq!(unknown, Err("Unknown publisher".into()));
}

#[test]
fn a_known_publisher_cannot_claim_another_publishers_topic() {
    let mut tracker = a_tracker();

    let wrong_topic = tracker.observe(
        PUBLISHER_ON_ANOTHER_TOPIC,
        FIRST_SEQUENCE,
        SUBSCRIBED_TOPIC,
        Reliability::Reliable,
    );

    assert_eq!(
        wrong_topic,
        Err("Delivery does not belong to this topic".into())
    );
}

#[test]
fn an_unknown_publishers_topic_mismatch_is_reported_first() {
    let mut tracker = a_tracker();

    let wrong_topic = tracker.observe(
        UNKNOWN_PUBLISHER_ON_ANOTHER_TOPIC,
        FIRST_SEQUENCE,
        SUBSCRIBED_TOPIC,
        Reliability::Reliable,
    );

    assert_eq!(
        wrong_topic,
        Err("Delivery does not belong to this topic".into())
    );
}

#[test]
fn publisher_topics_wrap_around_after_the_third_topic() {
    let assignments = [(0, 1), (1, 2), (2, 3), (3, 1), (4, 2), (5, 3)];

    for (publisher, topic) in assignments {
        let observed = a_three_topic_tracker(TopicId(topic)).observe(
            publisher,
            FIRST_SEQUENCE,
            TopicId(topic),
            Reliability::Reliable,
        );

        assert_eq!(
            observed,
            Ok(()),
            "Publisher {publisher} belongs to topic {topic}"
        );
    }
}
