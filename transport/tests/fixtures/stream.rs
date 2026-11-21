use super::tls::flow_controlled_tls;
use super::{INITIAL_FRAGMENT_BYTES, SERVER_NAME, loopback_address, within_timeout};
use protocol::FrameCodec;
use std::pin::pin;
use transport::quic::{Connection, Endpoint, FrameReader, SendStream};

pub async fn a_partial_frame_exchange(frame: &[u8]) -> PartialFrameExchange {
    let connection = a_connection_pair().await;
    let mut sender = within_timeout(connection.client.open_uni()).await.unwrap();
    within_timeout(sender.write_all(&frame[..INITIAL_FRAGMENT_BYTES]))
        .await
        .unwrap();
    let received = within_timeout(connection.server.accept_uni())
        .await
        .unwrap();
    PartialFrameExchange {
        connection,
        sender,
        reader: FrameReader::new(received, FrameCodec::default()),
    }
}

pub(super) async fn a_connection_pair() -> ConnectionPair {
    let (server_config, client_config) = flow_controlled_tls();
    let server_endpoint = Endpoint::server(server_config, loopback_address()).unwrap();
    let mut client_endpoint = Endpoint::client(loopback_address()).unwrap();
    client_endpoint.set_default_client_config(client_config);
    let (client, server) = connect_endpoints(&client_endpoint, &server_endpoint).await;
    ConnectionPair {
        client_endpoint,
        server_endpoint,
        client,
        server,
    }
}

async fn connect_endpoints(client: &Endpoint, server: &Endpoint) -> (Connection, Connection) {
    let connecting = client
        .connect(server.local_addr().unwrap(), SERVER_NAME)
        .unwrap();
    within_timeout(async { tokio::try_join!(connecting, accept_connection(server)).unwrap() }).await
}

async fn accept_connection(
    endpoint: &Endpoint,
) -> Result<Connection, transport::quic::ConnectionError> {
    endpoint
        .accept()
        .await
        .expect("the server accepts the peer")
        .await
}

pub(super) struct ConnectionPair {
    client_endpoint: Endpoint,
    server_endpoint: Endpoint,
    pub client: Connection,
    pub server: Connection,
}

pub struct PartialFrameExchange {
    connection: ConnectionPair,
    sender: SendStream,
    reader: FrameReader,
}

impl PartialFrameExchange {
    pub async fn cancel_read_after(&mut self, fragment: &[u8]) {
        let mut reading = pin!(self.reader.read());
        within_timeout(async {
            tokio::select! {
                result = &mut reading => panic!("the partial frame completed unexpectedly: {result:?}"),
                result = self.sender.write_all(fragment) => result.unwrap(),
            }
        }).await;
    }

    pub async fn complete_frame(&mut self, remainder: &[u8]) -> Vec<u8> {
        let (_, received) = within_timeout(async {
            tokio::join!(
                finish_frame(&mut self.sender, remainder),
                receive_frame(&mut self.reader)
            )
        })
        .await;
        received
    }

    pub async fn is_finished(&mut self) -> bool {
        within_timeout(self.reader.read()).await.unwrap().is_none()
    }

    pub async fn close(self) {
        self.connection.close().await;
    }
}

async fn finish_frame(sender: &mut SendStream, remainder: &[u8]) {
    sender.write_all(remainder).await.unwrap();
    sender.finish().unwrap();
}

async fn receive_frame(reader: &mut FrameReader) -> Vec<u8> {
    reader
        .read()
        .await
        .unwrap()
        .expect("the frame is complete")
        .to_vec()
}

impl ConnectionPair {
    pub async fn close(self) {
        self.client.close(0_u32.into(), b"fixture complete");
        self.server.close(0_u32.into(), b"fixture complete");
        self.client_endpoint
            .close(0_u32.into(), b"fixture complete");
        self.server_endpoint
            .close(0_u32.into(), b"fixture complete");
        within_timeout(async {
            tokio::join!(
                self.client_endpoint.wait_idle(),
                self.server_endpoint.wait_idle()
            );
        })
        .await;
    }
}
