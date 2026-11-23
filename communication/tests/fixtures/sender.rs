use super::stream::{ConnectionPair, a_connection_pair};
use super::{INITIAL_FRAGMENT_BYTES, an_encoded_delivery, within_timeout};
use crate::quic::{Connection, ConnectionError, FrameSender, RecvStream, SendFrameError};
use bytes::Bytes;
use protocol::Reliability;
use std::pin::pin;

pub const PEER_CLOSE_CODE: u32 = protocol::RESYNCHRONIZATION_REQUIRED_CODE;
pub const PEER_CLOSE_REASON: &[u8] = b"resynchronization required";

pub async fn a_stalled_sender_exchange() -> StalledSenderExchange {
    let connection = a_connection_pair().await;
    StalledSenderExchange {
        sender: FrameSender::new(connection.client.clone()),
        connection,
        receiving: None,
    }
}

pub async fn a_sender_with_a_closed_peer() -> StalledSenderExchange {
    let mut exchange = a_stalled_sender_exchange().await;
    exchange.complete_frame(an_encoded_delivery().into()).await;
    exchange
        .connection
        .server
        .close(PEER_CLOSE_CODE.into(), PEER_CLOSE_REASON);
    within_timeout(exchange.connection.client.closed()).await;
    exchange
}

pub struct StalledSenderExchange {
    connection: ConnectionPair,
    sender: FrameSender,
    receiving: Option<RecvStream>,
}

impl StalledSenderExchange {
    async fn complete_frame(&mut self, frame: Bytes) {
        let length = frame.len();
        let sending = self.sender.send(frame, Reliability::Reliable);
        let receiving = async {
            let mut stream = self.connection.server.accept_uni().await.unwrap();
            let mut bytes = vec![0; length];
            stream.read_exact(&mut bytes).await.unwrap();
            stream
        };
        let (sent, stream) = within_timeout(async { tokio::join!(sending, receiving) }).await;
        sent.unwrap();
        self.receiving = Some(stream);
    }

    pub async fn send(&mut self, frame: Bytes) -> Result<(), SendFrameError> {
        within_timeout(self.sender.send(frame, Reliability::Reliable)).await
    }

    pub fn sender_close_reason(&self) -> Option<ConnectionError> {
        self.connection.client.close_reason()
    }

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
