use super::{QuicExchange, a_quic_exchange, short_request_timeouts};
use crate::fixtures::authentication::{ShortLivedAuthenticationGateway, TestAuthenticationGateway};
use crate::fixtures::request_handler::subscriptions::a_subscribe_request;
use crate::fixtures::request_handler::{a_request_id, decode_frame};
use crate::fixtures::topic::a_topic_id;
use communication::{RelayConnection, TopicId};
use protocol::{Frame, FrameCodec, Packet, PublicationPermission};
use std::sync::Arc;

pub fn publication_topic() -> TopicId {
    TopicId(a_topic_id().0)
}

pub async fn a_datagram_service_exchange() -> (QuicExchange, RelayConnection) {
    let mut exchange = a_quic_exchange()
        .with_request_timeouts(short_request_timeouts())
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    let publisher = exchange.connect_sdk().await;
    (exchange, publisher)
}

pub async fn a_granted_datagram_player_exchange() -> (QuicExchange, RelayConnection) {
    granted_player_exchange(Arc::new(TestAuthenticationGateway::default())).await
}

pub async fn an_expiring_datagram_player_exchange() -> (QuicExchange, RelayConnection) {
    granted_player_exchange(Arc::new(ShortLivedAuthenticationGateway)).await
}

async fn granted_player_exchange(
    authentication: Arc<dyn authentication::AuthenticationGateway>,
) -> (QuicExchange, RelayConnection) {
    let mut exchange = a_quic_exchange()
        .with_authentication(authentication)
        .build()
        .await;
    exchange.peer.request(&a_subscribe_request().build()).await;
    let publisher = exchange.connect_player_sdk().await;
    let mut request = Vec::new();
    FrameCodec::default()
        .encode_into(
            Frame {
                request_id: a_request_id(),
                packet: Packet::GrantPublication(PublicationPermission {
                    client_id: publisher.client_id().unwrap(),
                    topic_id: publication_topic(),
                }),
            },
            &mut request,
        )
        .unwrap();
    let granted = exchange.peer.request(&request).await;
    assert_eq!(
        decode_frame(&granted).frame.packet,
        Packet::PublicationGranted
    );
    (exchange, publisher)
}
