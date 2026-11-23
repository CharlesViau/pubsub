use crate::fixtures::concurrency::*;
use crate::fixtures::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_publishers_reach_both_subscribers_in_per_publisher_order() {
    let server = a_test_server()
        .with_mailbox_capacity(TOTAL_PUBLICATIONS)
        .build();
    let mut first_publisher = server.connect().await;
    let mut second_publisher = server.connect().await;
    let mut first_subscriber = server.connect().await;
    let mut second_subscriber = server.connect().await;
    first_subscriber.subscribe(a_topic_id()).await.unwrap();
    second_subscriber.subscribe(a_topic_id()).await.unwrap();
    let [first_id, second_id] = PUBLISHER_IDS;

    let (first_sent, second_sent, first_received, second_received) = within_timeout(async {
        tokio::join!(
            publish_sequence(&mut first_publisher, first_id),
            publish_sequence(&mut second_publisher, second_id),
            receive_publications(&mut first_subscriber, TOTAL_PUBLICATIONS),
            receive_publications(&mut second_subscriber, TOTAL_PUBLICATIONS),
        )
    })
    .await;
    let mut first_received = first_received.unwrap();
    let mut second_received = second_received.unwrap();
    first_received.sort_by_key(|payload| payload.first().copied());
    second_received.sort_by_key(|payload| payload.first().copied());
    close_clients([
        first_publisher,
        second_publisher,
        first_subscriber,
        second_subscriber,
    ])
    .await;
    server.shutdown().await;

    assert!(first_sent.is_ok());
    assert!(second_sent.is_ok());
    assert_eq!(first_received, expected_publications(&PUBLISHER_IDS));
    assert_eq!(second_received, expected_publications(&PUBLISHER_IDS));
}

#[tokio::test]
async fn a_credit_blocked_subscriber_can_publish_without_blocking_a_healthy_subscriber() {
    let server = a_test_server().build();
    let mut blocked = server.connect_without_delivery_stream_credit().await;
    let mut healthy = server.connect().await;
    blocked.subscribe(a_topic_id()).await.unwrap();
    healthy.subscribe(a_topic_id()).await.unwrap();
    let publisher_id = PUBLISHER_IDS[0];

    let (published, received) = within_timeout(async {
        tokio::join!(
            publish_sequence(&mut blocked, publisher_id),
            receive_publications(&mut healthy, MESSAGES_PER_PUBLISHER),
        )
    })
    .await;
    close_clients([blocked, healthy]).await;
    server.shutdown().await;

    assert!(published.is_ok());
    assert_eq!(received.unwrap(), expected_publications(&[publisher_id]));
}

#[tokio::test]
async fn shutdown_completes_with_a_delivery_blocked_by_stream_credit() {
    let server = a_test_server().build();
    let mut client = server.connect_without_delivery_stream_credit().await;
    client.subscribe(a_topic_id()).await.unwrap();
    client.publish(a_topic_id(), a_payload()).await.unwrap();

    let (received, _) =
        within_timeout(async { tokio::join!(client.receive(), server.shutdown()) }).await;
    let receive_failed = received.is_err();
    drop(client);

    assert!(receive_failed);
}
