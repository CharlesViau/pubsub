use crate::fixtures::scripted_server::{
    a_reply, a_scripted_server, wrong_request_identifier_error,
};
use crate::fixtures::{a_client_id, a_client_subscription, a_topic_id, within_timeout};
use communication::quic::ReadFrameError;
use communication::{MessageError, RequestError};
use protocol::{Packet, SubscriptionRejection};

#[tokio::test]
async fn subscribing_a_client_sends_its_identifier_and_topic() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond_to_client_subscription(a_reply().with_packet(Packet::ClientSubscribed))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(result.is_ok());
    assert_eq!(request, Packet::SubscribeClient(a_client_subscription()));
}

#[tokio::test]
async fn unsubscribing_a_client_sends_its_identifier_and_topic() {
    let server = a_scripted_server().build();
    let (client, mut peer) = server.connect().await;
    let (mut sender, receiver) = client.split();

    let (result, request) = within_timeout(async {
        tokio::join!(
            sender.unsubscribe_client(a_client_id(), a_topic_id()),
            peer.respond_to_client_subscription(a_reply().with_packet(Packet::ClientUnsubscribed))
        )
    })
    .await;
    sender.close().await.unwrap();
    drop(receiver);
    server.shutdown().await;

    assert!(result.is_ok());
    assert_eq!(request, Packet::UnsubscribeClient(a_client_subscription()));
}

#[tokio::test]
async fn a_targeted_subscription_rejection_preserves_the_server_reason() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::SubscribeClientRejected(
                SubscriptionRejection::BrokerBusy
            )))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::SubscriptionRejected(
            SubscriptionRejection::BrokerBusy
        ))
    ));
}

#[tokio::test]
async fn a_targeted_unsubscription_rejection_preserves_the_server_reason() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.unsubscribe_client(a_client_id(), a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::UnsubscribeClientRejected(
                SubscriptionRejection::Unauthorized
            )))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::SubscriptionRejected(
            SubscriptionRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_targeted_subscription_reply_must_match_its_request_identifier() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request_id) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond(
                a_reply()
                    .with_packet(Packet::ClientSubscribed)
                    .with_wrong_request_id()
            )
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == wrong_request_identifier_error(request_id)
    ));
}

#[tokio::test]
async fn a_targeted_unsubscription_reply_cannot_complete_a_subscription() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond(a_reply().with_packet(Packet::ClientUnsubscribed))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == MessageError::from(protocol::ProtocolError::UnexpectedPacket)
    ));
}

#[tokio::test]
async fn a_self_subscription_reply_cannot_complete_a_targeted_subscription() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond(a_reply())
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == MessageError::from(protocol::ProtocolError::UnexpectedPacket)
    ));
}

#[tokio::test]
async fn a_self_subscription_rejection_cannot_complete_a_targeted_subscription() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond(
                a_reply().with_packet(Packet::SubscribeRejected(SubscriptionRejection::BrokerBusy))
            )
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Protocol(error)) if error == MessageError::from(protocol::ProtocolError::UnexpectedPacket)
    ));
}

#[tokio::test]
async fn an_incomplete_targeted_subscription_reply_at_stream_end_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.subscribe_client(a_client_id(), a_topic_id()),
            peer.respond_to_client_subscription(
                a_reply().with_packet(Packet::ClientSubscribed).truncated()
            )
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::Read(ReadFrameError::Truncated { .. }))
    ));
}
