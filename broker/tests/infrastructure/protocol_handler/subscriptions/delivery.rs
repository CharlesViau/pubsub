use crate::fixtures::client::another_client_id;
use crate::fixtures::payload::a_payload;
use crate::fixtures::protocol_handler::subscriptions::*;

#[tokio::test]
async fn subscribing_only_enables_delivery_for_the_server_selected_client() {
    let exchange = a_subscription_exchange()
        .without_subscriptions()
        .with_client_id(another_client_id())
        .build();
    let input = a_subscribe_request().build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    exchange.publish().await;
    let mut stopped = exchange.stop().await;
    let deliveries = take_deliveries(&mut stopped);

    assert_eq!(deliveries, [None, Some(a_payload().to_vec())]);
}

#[tokio::test]
async fn unsubscribing_only_stops_delivery_for_the_server_selected_client() {
    let exchange = a_subscription_exchange()
        .with_client_id(another_client_id())
        .build();
    let input = an_unsubscribe_request().build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    exchange.publish().await;
    let mut stopped = exchange.stop().await;
    let deliveries = take_deliveries(&mut stopped);

    assert_eq!(deliveries, [Some(a_payload().to_vec()), None]);
}
