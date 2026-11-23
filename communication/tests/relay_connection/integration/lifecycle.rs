use crate::fixtures::scripted_server::{a_delivery, a_scripted_server, encoded_frame};
use crate::fixtures::*;
use protocol::Frame;

#[tokio::test]
async fn connecting_and_closing_does_not_wait_for_a_delivery() {
    let server = a_test_server().build();

    let client = server.connect().await;
    let closed = within_timeout(client.close()).await;
    server.shutdown().await;

    assert!(closed.is_ok());
}

#[tokio::test]
async fn server_shutdown_ends_a_receive_without_a_delivery() {
    let server = a_test_server().build();
    let mut client = server.connect().await;
    client.subscribe(a_topic_id()).await.unwrap();

    server.shutdown().await;
    let receive_failed = within_timeout(client.receive()).await.is_err();
    drop(client);

    assert!(receive_failed);
}

#[tokio::test]
async fn dropping_the_client_closes_the_live_server_connection() {
    let server = a_scripted_server().build();
    let (client, peer) = server.connect().await;

    drop(client);
    let closed = peer.closed().await;
    server.shutdown().await;

    assert!(matches!(
        closed,
        communication::quic::ConnectionError::ApplicationClosed(_)
    ));
}

#[tokio::test]
async fn dropping_an_unused_receiver_preserves_publication_from_the_sender() {
    let server = a_test_server().build();
    let publisher = server.connect().await;
    let mut subscriber = server.connect().await;
    subscriber.subscribe(a_topic_id()).await.unwrap();
    let (mut sender, receiver) = publisher.split();

    drop(receiver);
    sender.publish(a_topic_id(), a_payload()).await.unwrap();
    let received = within_timeout(subscriber.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    sender.close().await.unwrap();
    subscriber.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(received, a_payload());
}

#[tokio::test]
async fn dropping_an_active_receiver_stops_the_reliable_delivery_stream() {
    let server = a_scripted_server().build();
    let (client, mut peer) = server.connect().await;
    let (sender, mut receiver) = client.split();
    peer.send_delivery_fragment(&encoded_frame(Frame::delivery(a_delivery())))
        .await;
    within_timeout(receiver.receive()).await.unwrap();

    drop(receiver);
    let stopped = peer.delivery_stopped().await;
    sender.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(stopped, Some(0_u32.into()));
}
