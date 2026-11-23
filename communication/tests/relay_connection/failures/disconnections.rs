use crate::fixtures::scripted_server::{a_reply, a_scripted_server};
use crate::fixtures::{a_client_id, within_timeout};
use communication::{ReceiveError, RequestError, SendPublicationError};
use protocol::{DisconnectRejection, Packet};

#[tokio::test]
async fn disconnecting_a_client_sends_its_identifier() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, request) = within_timeout(async {
        tokio::join!(
            client.disconnect_client(a_client_id()),
            peer.respond_to_disconnection(a_reply().with_packet(Packet::ClientDisconnected))
        )
    })
    .await;
    result.unwrap();
    client.close().await.unwrap();
    server.shutdown().await;

    assert_eq!(request, Packet::DisconnectClient(a_client_id()));
}

#[tokio::test]
async fn a_refused_disconnection_reports_the_reason_given_by_the_relay() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let refusal = Packet::DisconnectClientRejected(DisconnectRejection::ClientNotConnected);

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.disconnect_client(a_client_id()),
            peer.respond_to_disconnection(a_reply().with_packet(refusal))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::DisconnectRejected(
            DisconnectRejection::ClientNotConnected
        ))
    ));
}

#[tokio::test]
async fn a_client_disconnected_by_a_service_stops_receiving_with_that_reason() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;

    peer.close_with_code(protocol::DISCONNECTED_BY_SERVICE_CODE);
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(result, Err(ReceiveError::DisconnectedByService)));
}

#[tokio::test]
async fn a_close_by_a_service_is_a_typed_error_wherever_it_surfaces() {
    let server = a_scripted_server().build();
    let closed = server
        .remote_close_error(protocol::DISCONNECTED_BY_SERVICE_CODE)
        .await;

    let errors = (
        RequestError::from(closed.clone()),
        ReceiveError::from(closed.clone()),
        SendPublicationError::from(closed),
    );
    server.shutdown().await;

    assert!(matches!(
        errors,
        (
            RequestError::DisconnectedByService,
            ReceiveError::DisconnectedByService,
            SendPublicationError::DisconnectedByService
        )
    ));
}
