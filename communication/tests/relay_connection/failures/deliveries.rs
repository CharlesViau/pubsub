use crate::fixtures::scripted_server::{
    FRAME_PREFIX_BYTES, RECEIVE_CANCELLATION_TIMEOUT, a_delivery, a_scripted_server,
    an_unsupported_version_frame, encoded_frame, unsupported_version_error,
};
use crate::fixtures::{a_payload, within_timeout};
use communication::quic::{ConnectionError, ReadFrameError};
use communication::{MessageError, ReceiveError};
use protocol::{Frame, Packet, Reliability, RequestId};

#[tokio::test]
async fn a_response_on_the_delivery_stream_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let bytes = encoded_frame(Frame {
        request_id: RequestId::UNSOLICITED,
        packet: Packet::SubscribeAccepted,
    });

    peer.send_delivery_fragment(&bytes).await;
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(ReceiveError::Protocol(error)) if error == MessageError::from(protocol::ProtocolError::UnexpectedPacket)
    ));
}

#[tokio::test]
async fn an_unreliable_delivery_on_the_reliable_stream_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let delivery = protocol::Delivery {
        reliability: Reliability::Unreliable,
        ..a_delivery()
    };
    let bytes = encoded_frame(Frame::delivery(delivery));

    peer.send_delivery_fragment(&bytes).await;
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(ReceiveError::Protocol(error)) if error == MessageError::from(protocol::ProtocolError::UnexpectedReliability)
    ));
}

#[tokio::test]
async fn an_incomplete_delivery_at_stream_end_is_rejected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let mut bytes = encoded_frame(Frame::delivery(a_delivery()));
    bytes.pop();

    peer.send_delivery_fragment(&bytes).await;
    peer.finish_deliveries();
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(ReceiveError::Read(ReadFrameError::Truncated { .. }))
    ));
}

#[tokio::test]
async fn an_unsupported_delivery_version_is_rejected_and_closes_the_connection() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let bytes = an_unsupported_version_frame(Frame::delivery(a_delivery()));

    peer.send_delivery_fragment(&bytes).await;
    let result = within_timeout(client.receive()).await.map(|_| ());
    let closure = peer.closed().await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(ReceiveError::Protocol(error)) if error == unsupported_version_error()
    ));
    assert!(matches!(closure, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn cancelling_a_partial_delivery_allows_the_same_frame_to_resume() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;
    let bytes = encoded_frame(Frame::delivery(a_delivery()));
    let (prefix, body) = bytes.split_at(FRAME_PREFIX_BYTES);

    peer.send_delivery_fragment(prefix).await;
    let interrupted = tokio::time::timeout(RECEIVE_CANCELLATION_TIMEOUT, client.receive())
        .await
        .is_err();
    peer.send_delivery_fragment(body).await;
    let payload = within_timeout(client.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(interrupted);
    assert_eq!(payload, a_payload());
}

#[tokio::test]
async fn closing_the_sender_wakes_a_pending_receiver() {
    let server = a_scripted_server().build();
    let (client, _peer) = server.connect().await;
    let (sender, mut receiver) = client.split();

    let (received, closed) =
        within_timeout(async { tokio::join!(receiver.receive(), sender.close()) }).await;
    closed.unwrap();
    server.shutdown().await;

    assert!(received.is_err());
}
