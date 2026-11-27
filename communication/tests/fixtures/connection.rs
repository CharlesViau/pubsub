use super::tls::flow_controlled_tls;
use super::{FIRST_EXTENDED_PREFIX, SERVER_NAME, loopback_address, within_timeout};
use crate::quic::{
    Endpoint, FramedStream, QuicConnection, ReadFrameError, ReceiveFrameError, TransportConfig,
};
use protocol::{FrameCodec, Reliability};
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

pub fn a_connection_host() -> ConnectionHostBuilder {
    ConnectionHostBuilder {
        codec: FrameCodec::default(),
    }
}

pub struct ConnectionHostBuilder {
    codec: FrameCodec,
}

impl ConnectionHostBuilder {
    pub fn with_maximum_frame_bytes(mut self, maximum: usize) -> Self {
        self.codec = FrameCodec::new(NonZeroUsize::new(maximum).unwrap());
        self
    }

    pub fn build(self) -> ConnectionHost {
        let (mut server_config, mut client_config) = flow_controlled_tls();
        let limits = Arc::new(TransportConfig::default());
        server_config.transport_config(limits.clone());
        client_config.transport_config(limits);
        let server = Endpoint::server(server_config, loopback_address()).unwrap();
        let mut client = Endpoint::client(loopback_address()).unwrap();
        client.set_default_client_config(client_config);
        ConnectionHost {
            client,
            server,
            codec: self.codec,
        }
    }
}

pub struct ConnectionHost {
    client: Endpoint,
    server: Endpoint,
    codec: FrameCodec,
}

impl ConnectionHost {
    pub async fn connect(&self) -> ConnectionExchange {
        let connecting = self
            .client
            .connect(self.server.local_addr().unwrap(), SERVER_NAME)
            .unwrap();
        let accepting = async { self.server.accept().await.unwrap().await.unwrap() };
        let (client, server) = within_timeout(async { tokio::join!(connecting, accepting) }).await;
        ConnectionExchange {
            client: QuicConnection::new(client.unwrap(), self.codec),
            server: QuicConnection::new(server, self.codec),
        }
    }

    pub async fn close(self) {
        self.client.close(0_u32.into(), b"test complete");
        self.server.close(0_u32.into(), b"test complete");
        within_timeout(async { tokio::join!(self.client.wait_idle(), self.server.wait_idle()) })
            .await;
    }
}

pub struct ConnectionExchange {
    pub client: QuicConnection,
    pub server: QuicConnection,
}

impl ConnectionExchange {
    pub async fn close_client(&self) {
        self.client
            .close_with_explanation(b"first connection complete");
        within_timeout(self.server.closed()).await;
    }

    pub async fn exchange(&self, frame: &[u8]) -> Vec<u8> {
        let requesting = async {
            let mut stream = self.client.open_request_stream().await.unwrap();
            write_frame(&mut stream, frame).await;
            stream.read().await.unwrap().unwrap().to_vec()
        };
        let replying = async {
            let mut stream = self.server.accept_request_stream().await.unwrap();
            let request = stream.read().await.unwrap().unwrap().to_vec();
            write_frame(&mut stream, &request).await;
        };
        within_timeout(async { tokio::join!(requesting, replying).0 }).await
    }

    pub async fn exchange_while_waiting_for_delivery(
        &self,
        request: &[u8],
        delivery: &[u8],
    ) -> (Vec<u8>, Vec<u8>) {
        let mut receiver = self.client.reliable_receiver();
        let receiving = async { receiver.read().await.unwrap().unwrap().to_vec() };
        let mut receiving = pin!(receiving);
        poll_fn(|context| {
            assert!(receiving.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        let exchanging = async {
            let response = self.exchange(request).await;
            self.server
                .frame_sender()
                .send(delivery.to_vec().into(), Reliability::Reliable)
                .await
                .unwrap();
            response
        };
        within_timeout(async { tokio::join!(exchanging, receiving) }).await
    }

    pub async fn reject_oversized_request(&self) -> ReadFrameError {
        let sending = async {
            let mut stream = self.client.open_request_stream().await.unwrap();
            write_frame(&mut stream, &FIRST_EXTENDED_PREFIX).await;
        };
        let receiving = async {
            self.server
                .accept_request_stream()
                .await
                .unwrap()
                .read()
                .await
                .unwrap_err()
        };
        within_timeout(async { tokio::join!(sending, receiving).1 }).await
    }

    pub async fn reject_oversized_response(&self) -> ReadFrameError {
        let requesting = async {
            let mut stream = self.client.open_request_stream().await.unwrap();
            write_frame(&mut stream, &super::an_encoded_delivery()).await;
            stream.read().await.unwrap_err()
        };
        let replying = async {
            let mut stream = self.server.accept_request_stream().await.unwrap();
            stream.read().await.unwrap().unwrap();
            write_frame(&mut stream, &FIRST_EXTENDED_PREFIX).await;
        };
        within_timeout(async { tokio::join!(requesting, replying).0 }).await
    }

    pub async fn reject_oversized_delivery(&self) -> ReceiveFrameError {
        let sending = async {
            self.server
                .frame_sender()
                .send(FIRST_EXTENDED_PREFIX.to_vec().into(), Reliability::Reliable)
                .await
                .unwrap();
        };
        let receiving = async { self.client.reliable_receiver().read().await.unwrap_err() };
        within_timeout(async { tokio::join!(sending, receiving).1 }).await
    }
}

async fn write_frame(stream: &mut FramedStream, frame: &[u8]) {
    stream.write(frame).await.unwrap();
    stream.finish().unwrap();
}
