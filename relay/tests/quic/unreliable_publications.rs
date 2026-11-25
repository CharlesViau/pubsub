use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::quic::*;
use crate::fixtures::request_handler::{decode_delivery_datagram, decode_frame};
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
            decode_delivery_datagram(&delivered).frame.packet,
            matches!(expired, communication::quic::ConnectionError::ApplicationClosed(close)
                if String::from_utf8_lossy(&close.reason).contains("first request")),
        ),
        (
            Packet::Delivery(
                Delivery::new(publication_topic(), a_payload())
                    .sent_by(protocol::ClientId(2))
                    .with_reliability(Reliability::Unreliable)
            ),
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
            decode_delivery_datagram(&datagram).frame.packet,
            decode_frame(&reliable).frame.packet
        ),
        (
            Packet::Delivery(
                Delivery::new(publication_topic(), a_payload())
                    .sent_by(protocol::ClientId(2))
                    .with_reliability(Reliability::Unreliable)
            ),
            Packet::Delivery(
                Delivery::new(publication_topic(), another_payload())
                    .sent_by(protocol::ClientId(2))
            ),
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
        (
            decode_delivery_datagram(&delivered).frame.packet,
            closed,
            rejected
        ),
        (
            Packet::Delivery(Delivery { topic_id, reliability: Reliability::Unreliable, payload, .. }),
            ReceiveError::AuthenticationExpired,
            Err(SendPublicationError::AuthenticationExpired)
        ) if topic_id == publication_topic() && payload == a_payload()
    ));
}
