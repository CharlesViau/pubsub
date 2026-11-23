use super::tls::flow_controlled_tls;
use super::{INITIAL_FRAGMENT_BYTES, SERVER_NAME, loopback_address, within_timeout};
use crate::quic::{
    ClientConfig, Connection, Endpoint, FrameReader, ReadFrameError, SendStream, ServerConfig,
    TransportConfig,
};
use protocol::FrameCodec;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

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
    connect_with(server_config, client_config).await
}

async fn connect_with(server_config: ServerConfig, client_config: ClientConfig) -> ConnectionPair {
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

pub fn a_buffered_frame_exchange() -> BufferedFrameExchangeBuilder {
    BufferedFrameExchangeBuilder {
        wire: super::an_encoded_delivery(),
        codec: FrameCodec::default(),
    }
}

pub struct BufferedFrameExchangeBuilder {
    wire: Vec<u8>,
    codec: FrameCodec,
}

impl BufferedFrameExchangeBuilder {
    pub fn with_frame(mut self, frame: &[u8]) -> Self {
        self.wire = frame.to_vec();
        self
    }

    pub fn with_suffix(mut self, suffix: &[u8]) -> Self {
        self.wire.extend_from_slice(suffix);
        self
    }

    pub fn with_codec(mut self, codec: FrameCodec) -> Self {
        self.codec = codec;
        self
    }

    pub async fn build(self) -> BufferedFrameExchange {
        let (mut server_config, mut client_config) = flow_controlled_tls();
        let limits = Arc::new(TransportConfig::default());
        server_config.transport_config(limits.clone());
        client_config.transport_config(limits);
        let connection = connect_with(server_config, client_config).await;
        let mut sender = within_timeout(connection.client.open_uni()).await.unwrap();
        within_timeout(finish_frame(&mut sender, &self.wire)).await;
        let received = within_timeout(connection.server.accept_uni())
            .await
            .unwrap();
        BufferedFrameExchange {
            connection,
            reader: FrameReader::new(received, self.codec),
        }
    }
}

pub struct BufferedFrameExchange {
    connection: ConnectionPair,
    reader: FrameReader,
}

impl BufferedFrameExchange {
    pub async fn read(&mut self) -> Result<Option<Vec<u8>>, ReadFrameError> {
        within_timeout(self.reader.read())
            .await
            .map(|frame| frame.map(<[u8]>::to_vec))
    }

    pub async fn close(self) {
        self.connection.close().await;
    }
}

pub fn a_second_encoded_delivery() -> Vec<u8> {
    let mut frame = Vec::new();
    FrameCodec::default()
        .encode_into(
            protocol::Frame::delivery(protocol::Delivery {
                topic_id: protocol::TopicId(2),
                sender: protocol::ClientId::RELAY,
                reliability: protocol::Reliability::Reliable,
                payload: b"the following delivery",
            }),
            &mut frame,
        )
        .unwrap();
    frame
}

async fn connect_endpoints(client: &Endpoint, server: &Endpoint) -> (Connection, Connection) {
    let connecting = client
        .connect(server.local_addr().unwrap(), SERVER_NAME)
        .unwrap();
    within_timeout(async { tokio::try_join!(connecting, accept_connection(server)).unwrap() }).await
}

async fn accept_connection(
    endpoint: &Endpoint,
) -> Result<Connection, crate::quic::ConnectionError> {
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
    pub async fn start_frame(&mut self) -> bool {
        within_timeout(self.reader.start_frame()).await.unwrap()
    }

    pub async fn cancel_read_after(&mut self, fragment: &[u8]) {
        let mut reading = pin!(self.reader.read());
        within_timeout(async {
            tokio::select! {
                result = &mut reading => panic!("the partial frame completed unexpectedly: {result:?}"),
                result = self.sender.write_all(fragment) => result.unwrap(),
            }
        }).await;
    }

    pub async fn cancel_pending_read(&mut self) {
        self.start_frame().await;
        let mut reading = pin!(self.reader.read());
        poll_fn(|context| match reading.as_mut().poll(context) {
            Poll::Pending => Poll::Ready(()),
            Poll::Ready(result) => panic!("the partial frame completed unexpectedly: {result:?}"),
        })
        .await;
    }

    pub async fn complete_frame(&mut self, remainder: &[u8]) -> Vec<u8> {
        self.complete_frame_result(remainder).await.unwrap()
    }

    pub async fn complete_frame_result(
        &mut self,
        remainder: &[u8],
    ) -> Result<Vec<u8>, ReadFrameError> {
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

async fn receive_frame(reader: &mut FrameReader) -> Result<Vec<u8>, ReadFrameError> {
    Ok(reader
        .read()
        .await?
        .expect("the frame is complete")
        .to_vec())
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
