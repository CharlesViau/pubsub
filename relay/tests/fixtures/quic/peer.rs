use super::{SERVER_NAME, loopback_address, within_timeout};
use communication::quic::{
    ClientConfig, Connection, ConnectionError, Endpoint, RecvStream, SendStream,
};
use protocol::FrameCodec;
use std::net::SocketAddr;

pub struct QuicPeer {
    endpoint: Endpoint,
    connection: Connection,
    requests: SendStream,
    replies: RecvStream,
    deliveries: Option<RecvStream>,
}

impl QuicPeer {
    pub async fn authenticate(&mut self, token: &str) {
        let frame = protocol::Frame {
            request_id: protocol::RequestId(1),
            packet: protocol::Packet::Authenticate(protocol::AuthenticationRequest::new(token)),
        };
        let mut encoded = Vec::new();
        FrameCodec::default()
            .encode_into(frame, &mut encoded)
            .unwrap();
        let reply = self.request(&encoded).await;
        let decoded = FrameCodec::default().decode(&reply).unwrap().unwrap();
        assert!(matches!(
            decoded.frame.packet,
            protocol::Packet::AuthenticationAccepted(_)
        ));
    }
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
            replies,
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

    pub fn allow_delivery_stream(&self) {
        self.connection.set_max_concurrent_uni_streams(1_u32.into());
    }

    pub async fn delivery(&mut self) -> Vec<u8> {
        if self.deliveries.is_none() {
            let stream = within_timeout(self.connection.accept_uni()).await.unwrap();
            self.deliveries = Some(stream);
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

    pub fn disconnect(&self) {
        self.connection.close(0_u32.into(), b"peer disconnected");
    }

    pub async fn close(self) {
        self.connection.close(0_u32.into(), b"fixture complete");
        self.endpoint.close(0_u32.into(), b"fixture complete");
        within_timeout(self.endpoint.wait_idle()).await;
    }
}

async fn read_frame(stream: &mut RecvStream) -> Vec<u8> {
    within_timeout(async {
        let codec = FrameCodec::default();
        let mut frame = Vec::new();
        read_until(stream, &mut frame, protocol::MIN_FRAME_LENGTH_PREFIX_BYTES).await;
        let prefix_length = codec.required_prefix_length(&frame);
        read_until(stream, &mut frame, prefix_length).await;
        let frame_length = codec.declared_frame_length(&frame).unwrap().unwrap();
        read_until(stream, &mut frame, frame_length).await;
        frame
    })
    .await
}

async fn read_until(stream: &mut RecvStream, frame: &mut Vec<u8>, length: usize) {
    let received = frame.len();
    frame.resize(length, 0);
    stream.read_exact(&mut frame[received..]).await.unwrap();
}
