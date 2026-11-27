use crate::fixtures::broker::{a_broker, take_delivery_payloads};
use crate::fixtures::client::a_client_id;
use crate::fixtures::message_builder::a_message;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::topic::{
    a_topic_id, another_topic_id, capacity_for_one_message, capacity_for_two_messages,
};
use broker::domain::topic_registry::error::PublishError;

#[test]
fn publishing_to_a_full_topic_returns_the_rejected_message() {
    let mut broker = a_broker()
        .with_topic_capacity(a_topic_id(), capacity_for_one_message())
        .build();

    let result = broker.publish(a_message().build());

    assert!(matches!(
        result,
        Err(PublishError::TopicQueueFull(message))
            if message.topic_id() == a_topic_id() && message.payload() == a_payload()
    ));
}

#[test]
fn rejected_publication_preserves_the_queued_messages_in_fifo_order()
-> Result<(), Box<dyn std::error::Error>> {
    let mut broker = a_broker()
        .without_dispatched_messages()
        .with_pending_messages([
            a_message().build(),
            a_message().with_payload(another_payload()).build(),
        ])
        .build();

    let result = broker.publish(a_message().build());
    let reports = [
        broker.dispatch_next_topic_message(a_topic_id())?,
        broker.dispatch_next_topic_message(a_topic_id())?,
        broker.dispatch_next_topic_message(a_topic_id())?,
    ];
    let dispatched = reports.map(|report| report.is_some());
    let received =
        take_delivery_payloads(&mut broker, a_client_id(), capacity_for_two_messages() + 1)?;

    assert!(matches!(result, Err(PublishError::TopicQueueFull(_))));
    assert_eq!(dispatched, [true, true, false]);
    assert_eq!(
        received,
        [
            Some(a_payload().to_vec()),
            Some(another_payload().to_vec()),
            None
        ]
    );
    Ok(())
}

#[test]
fn dispatch_frees_space_to_retry_a_rejected_publication() -> Result<(), Box<dyn std::error::Error>>
{
    let mut broker = a_broker()
        .without_dispatched_messages()
        .with_topic_capacity(a_topic_id(), capacity_for_one_message())
        .build();
    let Err(PublishError::TopicQueueFull(rejected_message)) = broker.publish(a_message().build())
    else {
        panic!("the full topic should return the rejected message");
    };

    let first_report = broker.dispatch_next_topic_message(a_topic_id())?;
    broker.publish(rejected_message)?;
    let second_report = broker.dispatch_next_topic_message(a_topic_id())?;
    let next_report = broker.dispatch_next_topic_message(a_topic_id())?;
    let dispatched = [first_report, second_report, next_report].map(|report| report.is_some());
    let received =
        take_delivery_payloads(&mut broker, a_client_id(), capacity_for_two_messages() + 1)?;

    assert_eq!(dispatched, [true, true, false]);
    assert_eq!(
        received,
        [
            Some(another_payload().to_vec()),
            Some(a_payload().to_vec()),
            None
        ]
    );
    Ok(())
}

#[test]
fn each_topic_uses_its_own_capacity() {
    let mut broker = a_broker()
        .with_topic_capacity(a_topic_id(), capacity_for_one_message())
        .with_topic_capacity(another_topic_id(), capacity_for_two_messages())
        .with_pending_messages([
            a_message().build(),
            a_message().with_topic_id(another_topic_id()).build(),
        ])
        .build();

    let smaller_result = broker.publish(a_message().build());
    let larger_result = broker.publish(a_message().with_topic_id(another_topic_id()).build());
    let larger_overflow = broker.publish(a_message().with_topic_id(another_topic_id()).build());

    assert!(matches!(
        smaller_result,
        Err(PublishError::TopicQueueFull(_))
    ));
    assert!(larger_result.is_ok());
    assert!(matches!(
        larger_overflow,
        Err(PublishError::TopicQueueFull(_))
    ));
}

#[test]
fn registering_an_existing_topic_keeps_its_original_capacity() {
    let mut broker = a_broker()
        .with_topic_capacity(a_topic_id(), capacity_for_one_message())
        .build();

    broker.register_topic(a_topic_id(), capacity_for_two_messages());
    let result = broker.publish(a_message().build());

    assert!(matches!(result, Err(PublishError::TopicQueueFull(_))));
}
