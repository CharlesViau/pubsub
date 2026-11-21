use crate::fixtures::payload::a_payload;
use crate::fixtures::protocol_handler::subscriptions::*;
use crate::fixtures::protocol_handler::{
    a_request_id, a_response_buffer, another_request_id, decode_response,
};
use crate::fixtures::topic::another_topic_id;
use protocol::{DecodedFrame, Frame, Packet, SubscriptionRejection};

#[tokio::test]
async fn subscribing_returns_a_correlated_acceptance() {
    let exchange = a_subscription_exchange().without_subscriptions().build();
    let input = a_subscribe_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    let consumed = exchange.handle(&input, &mut output).await.unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(consumed, Some(input.len()));
    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: another_request_id(),
                packet: Packet::SubscribeAccepted
            },
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn unsubscribing_returns_a_correlated_acceptance() {
    let exchange = a_subscription_exchange().build();
    let input = an_unsubscribe_request()
        .with_request_id(another_request_id())
        .build();
    let mut output = Vec::new();

    let consumed = exchange.handle(&input, &mut output).await.unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(consumed, Some(input.len()));
    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: another_request_id(),
                packet: Packet::UnsubscribeAccepted
            },
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn an_existing_subscription_is_accepted_again() {
    let exchange = a_subscription_exchange().build();
    let input = a_subscribe_request().build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::SubscribeAccepted
            },
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn an_absent_subscription_can_be_unsubscribed_again() {
    let exchange = a_subscription_exchange().without_subscriptions().build();
    let input = an_unsubscribe_request().build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::UnsubscribeAccepted
            },
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn subscribing_to_an_unknown_topic_returns_a_correlated_rejection() {
    let exchange = a_subscription_exchange().build();
    let input = a_subscribe_request()
        .with_topic_id(another_topic_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::SubscribeRejected(SubscriptionRejection::TopicNotRegistered),
            },
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn unsubscribing_from_an_unknown_topic_returns_a_correlated_rejection() {
    let exchange = a_subscription_exchange().build();
    let input = an_unsubscribe_request()
        .with_topic_id(another_topic_id())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let response = decode_response(&output);
    exchange.stop().await;

    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::UnsubscribeRejected(SubscriptionRejection::TopicNotRegistered),
            },
            consumed: output.len(),
        }
    );
}

#[tokio::test]
async fn only_the_first_request_is_consumed_and_its_response_is_appended() {
    let exchange = a_subscription_exchange().without_subscriptions().build();
    let first = a_subscribe_request().build();
    let input = [first.clone(), an_unsubscribe_request().build()].concat();
    let mut output = a_response_buffer();
    let original_length = output.len();

    let consumed = exchange.handle(&input, &mut output).await.unwrap();
    let response = decode_response(&output[original_length..]);
    let mut stopped = exchange.stop().await;
    let deliveries = publish_and_take_deliveries(&mut stopped);

    assert_eq!(consumed, Some(first.len()));
    assert_eq!(&output[..original_length], a_response_buffer());
    assert_eq!(
        response,
        DecodedFrame {
            frame: Frame {
                request_id: a_request_id(),
                packet: Packet::SubscribeAccepted
            },
            consumed: output.len() - original_length,
        }
    );
    assert_eq!(deliveries, [Some(a_payload().to_vec()), None]);
}
