use crate::fixtures::client::a_client_id;
use crate::fixtures::request_handler::a_response_buffer;
use crate::fixtures::request_handler::disconnections::*;
use crate::request_handler::HandleRequestError;
use broker::ClientNotConnected;
use protocol::{DisconnectRejection, Packet};

#[tokio::test]
async fn a_service_request_disconnects_the_player_and_is_acknowledged() {
    let exchange = a_service_exchange();

    let outcome = exchange.handle(a_disconnect_request()).await;
    let mut stopped = exchange.finish().await;
    let player = stopped.take_next_message_for_client(a_client_id());

    assert_eq!(
        outcome,
        a_service_reply(a_disconnect_request(), Packet::ClientDisconnected)
    );
    assert!(matches!(player, Err(ClientNotConnected(id)) if id == a_client_id()));
}

#[tokio::test]
async fn disconnecting_a_player_that_already_left_is_rejected() {
    let exchange = a_service_exchange();
    let _first = exchange.handle(a_disconnect_request()).await;

    let outcome = exchange.handle(a_disconnect_request()).await;
    exchange.finish().await;

    assert_eq!(
        outcome,
        a_service_reply(
            a_disconnect_request(),
            Packet::DisconnectClientRejected(DisconnectRejection::ClientNotConnected),
        )
    );
}

#[tokio::test]
async fn a_service_cannot_be_disconnected_on_request() {
    let exchange = a_service_exchange();

    let outcome = exchange.handle(a_request_to_disconnect_a_service()).await;
    exchange.finish().await;

    assert_eq!(
        outcome,
        a_service_reply(
            a_request_to_disconnect_a_service(),
            Packet::DisconnectClientRejected(DisconnectRejection::Unauthorized),
        )
    );
}

#[tokio::test]
async fn a_full_queue_rejects_the_disconnection_and_leaves_the_player_connected() {
    let exchange = a_paused_service_exchange()
        .with_full_command_queue()
        .build();

    let outcome = exchange.handle(a_disconnect_request()).await;
    let mut stopped = exchange.finish().await;
    let player = stopped.take_next_message_for_client(a_client_id());

    assert_eq!(
        outcome,
        a_service_reply(
            a_disconnect_request(),
            Packet::DisconnectClientRejected(DisconnectRejection::BrokerBusy),
        )
    );
    assert!(player.is_ok());
}

#[tokio::test]
async fn a_disconnection_against_a_closed_broker_returns_no_wire_response() {
    let mut exchange = a_paused_service_exchange().build();
    exchange.close_broker();

    let outcome: ServiceExchangeOutcome = exchange.handle(a_disconnect_request()).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::BrokerClosed), a_response_buffer())
    );
}

#[tokio::test]
async fn a_lost_disconnection_reply_returns_no_wire_response() {
    let mut exchange = a_paused_service_exchange().build();

    let outcome = exchange.lose_reply(a_disconnect_request()).await;

    assert_eq!(
        outcome,
        (Err(HandleRequestError::ReplyLost), a_response_buffer())
    );
}
