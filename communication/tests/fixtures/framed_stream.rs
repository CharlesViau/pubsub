use super::stream::{ConnectionPair, a_connection_pair};
use super::{INITIAL_FRAGMENT_BYTES, within_timeout};
use crate::quic::{
    Connection, FramedStream, QuicConnection, ReadExactError, RecvStream, WriteError,
};
use protocol::FrameCodec;
use std::pin::pin;

pub async fn a_framed_write_exchange() -> FramedWriteExchange {
    let connection = a_connection_pair().await;
    let stream = within_timeout(
        QuicConnection::new(connection.client.clone(), FrameCodec::default()).open_request_stream(),
    )
    .await
    .unwrap();
    FramedWriteExchange {
        connection,
        stream,
        receiving: None,
    }
}

pub struct FramedWriteExchange {
    connection: ConnectionPair,
    pub stream: FramedStream,
    receiving: Option<RecvStream>,
}

impl FramedWriteExchange {
    pub async fn cancel_after_first_received_byte(&mut self, frame: &[u8]) -> Vec<u8> {
        let mut writing = pin!(self.stream.write(frame));
        let (stream, received) = within_timeout(async {
            tokio::select! {
                biased;
                result = &mut writing => panic!("the blocked write completed: {result:?}"),
                received = receive_first_byte(&self.connection.server) => received,
            }
        })
        .await;
        self.receiving = Some(stream);
        received
    }

    pub async fn write_frame(
        &mut self,
        frame: &[u8],
    ) -> (Result<(), WriteError>, Result<Vec<u8>, ReadExactError>) {
        let receiving = &mut self.receiving;
        let peer = &self.connection.server;
        let reading = async {
            if receiving.is_none() {
                *receiving = Some(peer.accept_bi().await.unwrap().1);
            }
            let mut bytes = vec![0; frame.len()];
            receiving.as_mut().unwrap().read_exact(&mut bytes).await?;
            Ok(bytes)
        };
        within_timeout(async { tokio::join!(self.stream.write(frame), reading) }).await
    }

    pub async fn close(self) {
        self.connection.close().await;
    }
}

async fn receive_first_byte(connection: &Connection) -> (RecvStream, Vec<u8>) {
    let (_, mut stream) = connection.accept_bi().await.unwrap();
    let mut bytes = vec![0; INITIAL_FRAGMENT_BYTES];
    stream.read_exact(&mut bytes).await.unwrap();
    (stream, bytes)
}
