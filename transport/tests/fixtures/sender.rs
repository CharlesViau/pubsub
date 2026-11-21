use super::stream::{ConnectionPair, a_connection_pair};
use super::{INITIAL_FRAGMENT_BYTES, within_timeout};
use bytes::Bytes;
use protocol::Reliability;
use std::pin::pin;
use transport::quic::{Connection, ConnectionError, FrameSender, RecvStream};

pub async fn a_stalled_sender_exchange() -> StalledSenderExchange {
    let connection = a_connection_pair().await;
    StalledSenderExchange {
        sender: FrameSender::new(connection.client.clone()),
        connection,
        receiving: None,
    }
}

pub struct StalledSenderExchange {
    connection: ConnectionPair,
    sender: FrameSender,
    receiving: Option<RecvStream>,
}

impl StalledSenderExchange {
    pub async fn cancel_after_first_received_byte(&mut self, frame: Bytes) -> Vec<u8> {
        let mut sending = pin!(self.sender.send(frame, Reliability::Reliable));
        let (stream, received) = within_timeout(async {
            tokio::select! {
                result = &mut sending => panic!("the blocked frame completed unexpectedly: {result:?}"),
                received = receive_initial_fragment(&self.connection.server) => received,
            }
        }).await;
        self.receiving = Some(stream);
        received
    }

    pub async fn peer_closed(&self) -> ConnectionError {
        within_timeout(self.connection.server.closed()).await
    }

    pub async fn close(self) {
        self.connection.close().await;
    }
}

async fn receive_initial_fragment(connection: &Connection) -> (RecvStream, Vec<u8>) {
    let mut stream = connection.accept_uni().await.unwrap();
    let mut received = vec![0; INITIAL_FRAGMENT_BYTES];
    stream.read_exact(&mut received).await.unwrap();
    (stream, received)
}
