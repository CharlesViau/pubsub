use super::{SERVER_NAME, loopback_address, within_timeout};
use protocol::FrameCodec;
use quinn::{ClientConfig, Connection, ConnectionError, Endpoint, FrameReader, SendStream};
use std::net::SocketAddr;
use transport::quic as quinn;

pub struct QuicPeer {
    endpoint: Endpoint,
    connection: Connection,
    requests: SendStream,
    replies: FrameReader,
    deliveries: Option<FrameReader>,
}

impl QuicPeer {
    pub async fn connect(address: SocketAddr, config: ClientConfig) -> Self {
        Self::try_connect(address, config)
            .await
            .expect("the loopback peer connects")
    }

    pub async fn try_connect(
        address: SocketAddr,
        config: ClientConfig,
    ) -> Result<Self, ConnectionError> {
        let mut endpoint = Endpoint::client(loopback_address()).unwrap();
        endpoint.set_default_client_config(config);
        let connection = within_timeout(endpoint.connect(address, SERVER_NAME).unwrap()).await?;
        let (requests, replies) = within_timeout(connection.open_bi()).await?;
        Ok(Self {
            endpoint,
            connection,
            requests,
            replies: FrameReader::new(replies, FrameCodec::default()),
            deliveries: None,
        })
    }

    pub async fn request(&mut self, frame: &[u8]) -> Vec<u8> {
        self.send_fragment(frame).await;
        self.reply().await
    }

    pub async fn send_fragment(&mut self, bytes: &[u8]) {
        within_timeout(self.requests.write_all(bytes))
            .await
            .unwrap();
    }

    pub async fn reply(&mut self) -> Vec<u8> {
        read_frame(&mut self.replies).await
    }

    pub fn finish_requests(&mut self) {
        self.requests.finish().unwrap();
    }

    pub async fn delivery(&mut self) -> Vec<u8> {
        if self.deliveries.is_none() {
            let stream = within_timeout(self.connection.accept_uni()).await.unwrap();
            self.deliveries = Some(FrameReader::new(stream, FrameCodec::default()));
        }
        read_frame(self.deliveries.as_mut().unwrap()).await
    }

    pub async fn datagram(&self) -> Vec<u8> {
        within_timeout(self.connection.read_datagram())
            .await
            .unwrap()
            .to_vec()
    }

    pub async fn closed(&self) -> ConnectionError {
        within_timeout(self.connection.closed()).await
    }

    pub async fn close(self) {
        self.connection.close(0_u32.into(), b"fixture complete");
        self.endpoint.close(0_u32.into(), b"fixture complete");
        within_timeout(self.endpoint.wait_idle()).await;
    }
}

async fn read_frame(reader: &mut FrameReader) -> Vec<u8> {
    within_timeout(reader.read())
        .await
        .unwrap()
        .expect("the peer sent a complete frame")
        .to_vec()
}
