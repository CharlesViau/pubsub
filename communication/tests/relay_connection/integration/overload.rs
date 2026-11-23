use crate::fixtures::overload::*;
use crate::fixtures::*;
use communication::{ReceiveError, RequestError};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_overflow_requests_resynchronization_without_interrupting_healthy_clients() {
    let mut exchange = an_overload_exchange().await;

    let received = exchange.overflow_lagging_subscriber().await;
    let must_resynchronize = matches!(
        within_timeout(exchange.lagging.receive()).await,
        Err(ReceiveError::ResynchronizationRequired)
    );
    let later_request = exchange.lagging.subscribe(another_topic_id()).await;
    exchange.close().await;

    assert_eq!(received, overflow_payloads());
    assert!(must_resynchronize);
    assert!(matches!(
        later_request,
        Err(RequestError::ResynchronizationRequired)
    ));
}

#[tokio::test]
async fn an_explicitly_reconnected_subscriber_receives_new_publications() {
    let mut exchange = an_overload_exchange().await;
    exchange.overflow_lagging_subscriber().await;
    let _ = within_timeout(exchange.lagging.receive()).await;
    let mut reconnected = exchange.server.connect().await;
    reconnected.subscribe(a_topic_id()).await.unwrap();

    exchange.publish(another_payload()).await;
    let received = within_timeout(reconnected.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    reconnected.close().await.unwrap();
    exchange.close().await;

    assert_eq!(received, another_payload());
}
