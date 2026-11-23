use crate::fixtures::broker_task::support::complete;
use crate::fixtures::client::another_client_id;
use crate::fixtures::payload::a_payload;
use crate::fixtures::request_handler::subscriptions::*;
use crate::fixtures::request_handler::{a_response_buffer, another_request_id, decode_frame};
use crate::request_handler::HandleRequestError;
use broker::ClientRole;
use protocol::{Frame, Packet, SubscriptionRejection};

#[tokio::test]
async fn a_targeted_subscription_replies_to_the_requester_and_delivers_to_the_target() {
    let exchange = a_subscription_exchange().without_subscriptions().build();
    let input = a_subscribe_request()
        .for_client(another_client_id())
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    let consumed = exchange.handle(&input, &mut output).await.unwrap();
    exchange.publish().await;
    let mut stopped = exchange.stop().await;
    let deliveries = take_deliveries(&mut stopped);

    assert_eq!(
        (consumed, decode_frame(&output).frame, deliveries),
        (
            Some(input.len()),
            Frame {
                request_id: another_request_id(),
                packet: Packet::ClientSubscribed,
            },
            [None, Some(a_payload().to_vec())]
        ),
    );
}

#[tokio::test]
async fn a_targeted_unsubscription_preserves_the_requesters_subscription() {
    let exchange = a_subscription_exchange().build();
    let input = an_unsubscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    exchange.publish().await;
    let mut stopped = exchange.stop().await;
    let deliveries = take_deliveries(&mut stopped);

    assert_eq!(
        (decode_frame(&output).frame.packet, deliveries),
        (
            Packet::ClientUnsubscribed,
            [Some(a_payload().to_vec()), None]
        ),
    );
}

#[tokio::test]
async fn a_player_cannot_use_a_service_target_to_authorize_a_subscription() {
    let exchange = a_subscription_exchange()
        .with_role(ClientRole::Player)
        .without_subscriptions()
        .build();
    let input = a_subscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    let mut stopped = exchange.stop().await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(
        (decode_frame(&output).frame.packet, deliveries),
        (
            Packet::SubscribeClientRejected(SubscriptionRejection::Unauthorized),
            [None, None]
        ),
    );
}

#[tokio::test]
async fn a_player_cannot_use_a_service_target_to_authorize_an_unsubscription() {
    let exchange = a_subscription_exchange()
        .with_role(ClientRole::Player)
        .build();
    let input = an_unsubscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap();
    let mut stopped = exchange.stop().await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(
        (decode_frame(&output).frame.packet, deliveries),
        (
            Packet::UnsubscribeClientRejected(SubscriptionRejection::Unauthorized),
            [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
        ),
    );
}

#[tokio::test]
async fn a_full_queue_returns_a_busy_rejection_for_a_targeted_subscription() {
    let (handler, task) = a_subscription_exchange_with_a_full_command_queue();
    let input = a_subscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = Vec::new();

    handle_subscription(&handler, &input, &mut output)
        .await
        .unwrap();
    drop(handler);
    complete(tokio::spawn(task.run())).await;

    assert_eq!(
        decode_frame(&output).frame.packet,
        Packet::SubscribeClientRejected(SubscriptionRejection::BrokerBusy)
    );
}

#[tokio::test]
async fn a_full_queue_rejects_a_targeted_unsubscription_and_preserves_membership() {
    let (handler, task) = a_subscription_exchange_with_a_full_command_queue();
    let input = an_unsubscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = Vec::new();

    handle_subscription(&handler, &input, &mut output)
        .await
        .unwrap();
    drop(handler);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(
        (decode_frame(&output).frame.packet, deliveries),
        (
            Packet::UnsubscribeClientRejected(SubscriptionRejection::BrokerBusy),
            [Some(a_payload().to_vec()), Some(a_payload().to_vec())]
        ),
    );
}

#[tokio::test]
async fn a_targeted_subscription_against_a_closed_broker_writes_no_reply() {
    let handler = a_closed_subscription_handler();
    let input = a_subscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = a_response_buffer();

    let result = handle_subscription(&handler, &input, &mut output).await;

    assert_eq!(
        (result, output),
        (Err(HandleRequestError::BrokerClosed), a_response_buffer())
    );
}

#[tokio::test]
async fn a_targeted_unsubscription_against_a_closed_broker_writes_no_reply() {
    let handler = a_closed_subscription_handler();
    let input = an_unsubscribe_request()
        .for_client(another_client_id())
        .build();
    let mut output = a_response_buffer();

    let result = handle_subscription(&handler, &input, &mut output).await;

    assert_eq!(
        (result, output),
        (Err(HandleRequestError::BrokerClosed), a_response_buffer())
    );
}

#[tokio::test]
async fn losing_a_targeted_subscription_reply_reports_an_unknown_outcome() {
    let input = a_subscribe_request()
        .for_client(another_client_id())
        .build();

    let outcome = lose_subscription_reply(&input).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::ReplyLost), a_response_buffer())
    );
}

#[tokio::test]
async fn losing_a_targeted_unsubscription_reply_reports_an_unknown_outcome() {
    let input = an_unsubscribe_request()
        .for_client(another_client_id())
        .build();

    let outcome = lose_subscription_reply(&input).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::ReplyLost), a_response_buffer())
    );
}
