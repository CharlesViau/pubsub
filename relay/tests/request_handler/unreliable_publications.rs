use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::quic::within_timeout;
use crate::fixtures::request_handler::unreliable_publications::*;
use crate::fixtures::request_handler::{
    an_in_memory_publisher, an_in_memory_publisher_with_service, an_in_memory_request_processor,
    an_in_memory_request_processor_for, complete_immediately,
};
use crate::fixtures::topic::a_topic_id;

#[tokio::test]
async fn an_ungranted_player_datagram_is_rejected_without_mutating_the_broker() {
    let (handler, running) = an_ungranted_datagram_handler();

    let outcome = within_timeout(
        handler.handle_unreliable_publication(&an_unreliable_publication_datagram()),
    )
    .await;
    let mut stopped = within_timeout(running.shutdown()).await.unwrap();
    let delivered = stopped
        .take_next_message_for_client(another_client_id())
        .unwrap();
    let pending = stopped.dispatch_next_topic_message(a_topic_id()).unwrap();

    assert_eq!(
        (
            matches!(outcome, Ok(None)),
            delivered.is_none(),
            pending.is_none()
        ),
        (true, true, true)
    );
}

#[test]
fn the_largest_datagram_is_delivered_when_its_sender_fits_in_the_room_it_left() {
    let publisher = an_in_memory_publisher();
    let handler = an_in_memory_request_processor(publisher.clone());

    let outcome = complete_immediately(
        handler.handle_unreliable_publication(&the_largest_publication_datagram()),
    );
    let received = publisher.take_next_message_for_client(a_client_id());

    assert_eq!(
        (matches!(outcome, Ok(Some(_))), received.is_some()),
        (true, true)
    );
}

#[test]
fn a_datagram_whose_delivery_would_not_fit_is_dropped_before_the_broker_sees_it() {
    let sender = a_client_with_a_two_byte_id();
    let publisher = an_in_memory_publisher_with_service(sender);
    let handler = an_in_memory_request_processor_for(sender, publisher.clone());

    let outcome = complete_immediately(
        handler.handle_unreliable_publication(&the_largest_publication_datagram()),
    );
    let received = publisher.take_next_message_for_client(a_client_id());

    assert_eq!(
        (matches!(outcome, Ok(None)), received.is_none()),
        (true, true)
    );
}
