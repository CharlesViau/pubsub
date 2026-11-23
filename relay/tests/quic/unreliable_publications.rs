use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::quic::*;
use crate::fixtures::request_handler::decode_frame;
use communication::{ReceiveError, SendPublicationError};
use protocol::{Delivery, Packet, Reliability};

#[tokio::test]
async fn an_unreliable_sdk_service_can_publish_after_the_control_admission_deadline() {
    let (exchange, mut publisher) = a_datagram_service_exchange().await;

    let expired = exchange.wait_for_an_idle_player_to_expire().await;
    within_timeout(publisher.publish_unreliable(publication_topic(), a_payload()))
        .await
        .unwrap();
    let delivered = exchange.peer.datagram().await;
    publisher.close().await.unwrap();
    exchange.shutdown().await;

    assert_eq!(
        (
            decode_frame(&delivered).frame.packet,
            matches!(expired, communication::quic::ConnectionError::ApplicationClosed(close)
                if String::from_utf8_lossy(&close.reason).contains("first request")),
        ),
        (
            Packet::Delivery(Delivery {
                topic_id: publication_topic(),
                sender: protocol::ClientId(2), // the relay stamps the publishing connection
                reliability: Reliability::Unreliable,
                payload: a_payload(),
            }),
            true,
        )
    );
}

#[tokio::test]
async fn a_granted_player_can_mix_unreliable_and_reliable_publications() {
    let (mut exchange, mut publisher) = a_granted_datagram_player_exchange().await;

    within_timeout(publisher.publish_unreliable(publication_topic(), a_payload()))
        .await
        .unwrap();
    let datagram = exchange.peer.datagram().await;
    within_timeout(publisher.publish(publication_topic(), another_payload()))
        .await
        .unwrap();
    let reliable = exchange.peer.delivery().await;
    publisher.close().await.unwrap();
    exchange.shutdown().await;

    assert_eq!(
        (
            decode_frame(&datagram).frame.packet,
            decode_frame(&reliable).frame.packet
        ),
        (
            Packet::Delivery(Delivery {
                topic_id: publication_topic(),
                sender: protocol::ClientId(2), // the relay stamps the publishing connection
                reliability: Reliability::Unreliable,
                payload: a_payload()
            }),
            Packet::Delivery(Delivery {
                topic_id: publication_topic(),
                sender: protocol::ClientId(2), // the relay stamps the publishing connection
                reliability: Reliability::Reliable,
                payload: another_payload()
            }),
        )
    );
}

#[tokio::test]
async fn authentication_expiry_stops_a_granted_unreliable_publisher() {
    let (exchange, mut publisher) = an_expiring_datagram_player_exchange().await;

    within_timeout(publisher.publish_unreliable(publication_topic(), a_payload()))
        .await
        .unwrap();
    let delivered = exchange.peer.datagram().await;
    let closed = within_timeout(publisher.receive()).await.unwrap_err();
    let rejected = publisher
        .publish_unreliable(publication_topic(), another_payload())
        .await;
    publisher.close().await.unwrap();
    exchange.shutdown().await;

    assert!(matches!(
        (decode_frame(&delivered).frame.packet, closed, rejected),
        (
            Packet::Delivery(Delivery { topic_id, reliability: Reliability::Unreliable, payload, .. }),
            ReceiveError::AuthenticationExpired,
            Err(SendPublicationError::AuthenticationExpired)
        ) if topic_id == publication_topic() && payload == a_payload()
    ));
}
