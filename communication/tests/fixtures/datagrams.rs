use crate::quic::QuicConnection;
use protocol::Reliability;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

pub const FIRST_DATAGRAM: &[u8] = b"first datagram";
const SECOND_DATAGRAM: &[u8] = b"second separate datagram";

pub fn expected_datagrams() -> Vec<Vec<u8>> {
    vec![FIRST_DATAGRAM.to_vec(), SECOND_DATAGRAM.to_vec()]
}

pub async fn send_one_datagram(connection: &QuicConnection) {
    connection
        .frame_sender()
        .send(FIRST_DATAGRAM.into(), Reliability::Unreliable)
        .await
        .unwrap();
}

pub async fn send_datagrams(connection: &QuicConnection) {
    let mut sender = connection.frame_sender();
    for bytes in [FIRST_DATAGRAM, SECOND_DATAGRAM] {
        sender
            .send(bytes.into(), Reliability::Unreliable)
            .await
            .unwrap();
    }
}

pub async fn cancel_pending_datagram_read(connection: &QuicConnection) {
    let mut receiving = pin!(connection.read_datagram());
    poll_fn(|context| {
        assert!(receiving.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
}
