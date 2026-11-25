use crate::fixtures::datagrams::*;
use crate::fixtures::scripted_server::a_scripted_server;
use crate::fixtures::within_timeout;
use communication::MessageLimits;
use communication::quic::ConnectionError;
use communication::{MessageError, ReceiveError};
use protocol::DecodeError;
use std::num::NonZeroUsize;

#[tokio::test]
async fn malformed_datagrams_are_rejected_and_close_the_connection() {
    for (case, bytes, expected) in invalid_datagrams() {
        let server = a_scripted_server().build();
        let (mut client, peer) = server.connect().await;

        peer.send_delivery_datagram(&bytes);
        let result = within_timeout(client.receive()).await;
        let error = match result {
            Err(ReceiveError::Protocol(error)) => Some(error),
            _ => None,
        };
        let closed = matches!(peer.closed().await, ConnectionError::ApplicationClosed(_));
        client.close().await.unwrap();
        server.shutdown().await;

        assert_eq!((error, closed), (Some(expected.into()), true), "{case}");
    }
}

#[tokio::test]
async fn an_oversized_datagram_obeys_the_client_frame_limit() {
    let bytes = an_unreliable_datagram();
    let length = bytes.len();
    let maximum = length - 1;
    let server = a_scripted_server()
        .with_message_limits(MessageLimits::new(NonZeroUsize::new(maximum).unwrap()))
        .build();
    let (mut client, peer) = server.connect().await;

    peer.send_delivery_datagram(&bytes);
    let result = within_timeout(client.receive()).await.map(|_| ());
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(result, Err(ReceiveError::Protocol(error))
    if error == MessageError::from(protocol::ProtocolError::Decode(
        DecodeError::FrameTooLarge { length, maximum }
    ))));
}
