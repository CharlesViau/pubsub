use crate::fixtures::datagrams::*;
use crate::fixtures::scripted_server::{
    FRAME_PREFIX_BYTES, RECEIVE_CANCELLATION_TIMEOUT, a_delivery, a_scripted_server,
    an_unreliable_publication, encoded_frame,
};
use crate::fixtures::*;
use protocol::{Frame, Reliability};

#[tokio::test]
async fn an_unreliable_publication_does_not_wait_for_a_server_response() {
    let server = a_scripted_server()
        .with_request_timeout(crate::fixtures::scripted_server::REQUEST_TIMEOUT)
        .build();
    let (mut client, _peer) = server.connect().await;

    let submitted = client.publish_unreliable(a_topic_id(), a_payload()).await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(submitted.is_ok());
}

#[tokio::test]
async fn an_unreliable_publication_is_sent_as_one_compact_datagram() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;

    client
        .publish_unreliable(a_topic_id(), a_payload())
        .await
        .unwrap();
    let bytes = peer.publication_datagram().await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(the_request_in(&bytes), an_unreliable_publication());
}

#[tokio::test]
async fn an_unsupported_peer_is_reported_without_falling_back_to_reliable_publication() {
    let server = a_scripted_server().without_publication_datagrams().build();
    let (mut client, _peer) = server.connect().await;

    let result = client.publish_unreliable(a_topic_id(), a_payload()).await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(communication::SendPublicationError::UnsupportedByPeer)
    ));
}

#[tokio::test]
async fn an_unreliable_publication_is_received_without_opening_a_reliable_delivery_stream() {
    let server = a_test_server().build();
    let mut client = server.connect_without_delivery_stream_credit().await;
    client.subscribe(a_topic_id()).await.unwrap();

    client
        .publish_unreliable(a_topic_id(), a_payload())
        .await
        .unwrap();
    let delivery = within_timeout(client.receive()).await.unwrap();
    let received = (
        delivery.topic_id,
        delivery.reliability,
        delivery.payload.to_vec(),
    );
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(
        received,
        (a_topic_id(), Reliability::Unreliable, a_payload().to_vec())
    );
}

#[tokio::test]
async fn an_oversized_datagram_is_rejected_locally_without_closing_the_connection() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;
    let oversized = peer.a_payload_exceeding_the_datagram_limit();

    let rejected = client.publish_unreliable(a_topic_id(), &oversized).await;
    client
        .publish_unreliable(a_topic_id(), a_payload())
        .await
        .unwrap();
    let received = peer.publication_datagram().await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(
        (
            matches!(rejected, Err(communication::SendPublicationError::TooLarge)),
            the_request_in(&received)
        ),
        (true, an_unreliable_publication())
    );
}

#[tokio::test]
async fn a_datagram_does_not_discard_a_cancelled_partial_reliable_delivery() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let bytes = encoded_frame(Frame::delivery(a_delivery()));
    let (prefix, body) = bytes.split_at(FRAME_PREFIX_BYTES);
    peer.send_delivery_fragment(prefix).await;

    let cancelled = tokio::time::timeout(RECEIVE_CANCELLATION_TIMEOUT, client.receive())
        .await
        .is_err();
    peer.send_delivery_datagram(&a_second_unreliable_datagram());
    let first = within_timeout(client.receive()).await.unwrap();
    let first = (first.payload.to_vec(), first.reliability);
    peer.send_delivery_fragment(body).await;
    let second = within_timeout(client.receive()).await.unwrap();
    let second = (second.payload.to_vec(), second.reliability);
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!((cancelled, [first, second]), (true, mixed_deliveries()));
}

#[tokio::test]
async fn split_handles_receive_both_delivery_modes_without_assuming_cross_channel_order() {
    let server = a_test_server().build();
    let mut client = server.connect().await;
    client.subscribe(a_topic_id()).await.unwrap();
    let (mut sender, mut receiver) = client.split();

    sender.publish(a_topic_id(), a_payload()).await.unwrap();
    sender
        .publish_unreliable(a_topic_id(), another_payload())
        .await
        .unwrap();
    let mut received = Vec::new();
    for _ in 0..2 {
        let delivery = within_timeout(receiver.receive()).await.unwrap();
        received.push((delivery.payload.to_vec(), delivery.reliability));
    }
    received.sort_by(|first, second| first.0.cmp(&second.0));
    sender.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(
        received,
        [
            (a_payload().to_vec(), Reliability::Reliable),
            (another_payload().to_vec(), Reliability::Unreliable),
        ]
    );
}
