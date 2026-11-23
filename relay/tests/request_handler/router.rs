use crate::fixtures::broker::take_delivery_payloads;
use crate::fixtures::broker_task::support::complete;
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::a_payload;
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;
use crate::fixtures::request_handler::*;
use crate::fixtures::topic::{a_topic_id, capacity_for_one_message};
use crate::request_handler::HandleRequestError;
use protocol::Packet;

#[tokio::test]
async fn nonoperational_packets_preserve_router_output_subscriptions_and_publications() {
    for (packet, input) in nonoperational_router_frames() {
        let (handler, running) = a_request_handler_with_a_subscribed_observer();
        let mut output = a_response_buffer();

        let result = handler
            .handle_next(&input, &mut output)
            .await
            .map(|handled| handled.map(|request| request.consumed));
        let mut broker = complete(running.shutdown()).await;
        let observed = observe_router_broker(&mut broker);

        assert_eq!(
            (result, output, observed),
            (
                Err(HandleRequestError::UnexpectedRequest),
                a_response_buffer(),
                ([true, true], true, [false, true])
            ),
            "packet {packet:?}"
        );
    }
}

#[tokio::test]
async fn the_first_request_subscribes_and_appends_one_response_without_publishing() {
    let (handler, running) = a_request_handler();
    let input = a_subscription_followed_by_a_publication();
    let mut output = a_response_buffer();
    let original_length = output.len();

    let consumed = complete(handler.handle_next(&input, &mut output))
        .await
        .unwrap()
        .consumed;
    let response = decode_frame(&output[original_length..]);
    let mut stopped = complete(running.shutdown()).await;
    let received = stopped.take_next_message_for_client(a_client_id()).unwrap();
    let subscribed = stopped.unsubscribe(a_client_id(), a_topic_id()).unwrap();

    assert_eq!(consumed, a_subscribe_request().build().len());
    assert_eq!(&output[..original_length], a_response_buffer());
    assert_eq!(response.frame.request_id, a_request_id());
    assert_eq!(response.frame.packet, Packet::SubscribeAccepted);
    assert_eq!(response.consumed, output.len() - original_length);
    assert!(received.is_none());
    assert!(subscribed);
}

#[tokio::test]
async fn handling_the_remainder_publishes_once_and_appends_its_response() {
    let (handler, running) = a_request_handler();
    let input = a_subscription_followed_by_a_publication();
    let mut output = a_response_buffer();
    let first_consumed = complete(handler.handle_next(&input, &mut output))
        .await
        .unwrap()
        .consumed;
    let original_output = output.clone();

    let consumed = complete(handler.handle_next(&input[first_consumed..], &mut output))
        .await
        .unwrap()
        .consumed;
    let response = decode_frame(&output[original_output.len()..]);
    let mut stopped = complete(running.shutdown()).await;
    let deliveries =
        take_delivery_payloads(&mut stopped, a_client_id(), capacity_for_one_message() + 1)
            .unwrap();

    assert_eq!(consumed, input.len() - first_consumed);
    assert_eq!(&output[..original_output.len()], original_output);
    assert_eq!(response.frame.request_id, another_request_id());
    assert_eq!(response.frame.packet, Packet::PublishAccepted);
    assert_eq!(response.consumed, output.len() - original_output.len());
    assert_eq!(deliveries, [Some(a_payload().to_vec()), None]);
}
