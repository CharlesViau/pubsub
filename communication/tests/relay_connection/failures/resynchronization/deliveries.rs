use crate::fixtures::scripted_server::{
    UNKNOWN_CLOSE_CODE, a_delivery, a_scripted_server, encoded_frame,
};
use crate::fixtures::within_timeout;
use communication::ReceiveError;
use communication::quic::ConnectionError;
use protocol::Frame;

#[tokio::test]
async fn closure_before_a_delivery_stream_reports_that_resynchronization_is_required() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;

    peer.require_resynchronization();
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(ReceiveError::ResynchronizationRequired)
    ));
}

#[tokio::test]
async fn closure_during_a_delivery_read_reports_that_resynchronization_is_required() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    peer.send_delivery_fragment(&encoded_frame(Frame::delivery(a_delivery())))
        .await;
    within_timeout(client.receive()).await.unwrap();

    let (result, _) = within_timeout(async {
        tokio::join! {
            biased;
            client.receive(),
            async { peer.require_resynchronization(); }
        }
    })
    .await;
    let result = result.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(ReceiveError::ResynchronizationRequired)
    ));
}

#[tokio::test]
async fn a_later_receive_preserves_the_resynchronization_reason() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;

    peer.require_resynchronization();
    let _ = within_timeout(client.receive()).await;
    let next_receive = client.receive().await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        next_receive,
        Err(ReceiveError::ResynchronizationRequired)
    ));
}

#[tokio::test]
async fn an_unknown_peer_close_code_remains_a_connection_error() {
    let server = a_scripted_server().build();
    let (mut client, peer) = server.connect().await;

    peer.close_with_code(UNKNOWN_CLOSE_CODE);
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(result,
        Err(ReceiveError::Connection(ConnectionError::ApplicationClosed(error)))
        if error.error_code == UNKNOWN_CLOSE_CODE.into()
    ));
}
