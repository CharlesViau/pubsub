use crate::{
    ConnectionLimits, DEFAULT_DELIVERY_BATCH_SIZE, QuicServerConfig, QuicServerConfigError,
    RequestTimeouts, TopicConfig,
};
use broker::TopicId;
use communication::quic;
use communication::quic::{ConnectionLimitsError, ServerCommunicationConfigError};
use protocol::{
    ClientId, ClientSubscription, Frame, FrameCodec, Packet, PublicationPermission, RequestId,
};
use std::future::{Future, poll_fn};
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

const COMMAND_CAPACITY: usize = 16;
const MAILBOX_CAPACITY: usize = 2;
const DELIVERY_CACHE_CAPACITY: usize = 16;
const SERVER_NAME: &str = "localhost";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
pub const CUSTOM_IDLE_TIMEOUT: Duration = Duration::from_secs(1);
pub const CUSTOM_DATAGRAM_RECEIVE_BYTES: usize = 64;

pub fn a_config() -> QuicServerConfig {
    QuicServerConfig {
        authentication: None,
        command_capacity: NonZeroUsize::new(COMMAND_CAPACITY).unwrap(),
        client_mailbox_capacity: NonZeroUsize::new(MAILBOX_CAPACITY).unwrap(),
        max_connections: NonZeroUsize::MIN,
        encoded_delivery_capacity: NonZeroUsize::new(DELIVERY_CACHE_CAPACITY).unwrap(),
        delivery_batch_size: NonZeroUsize::new(DEFAULT_DELIVERY_BATCH_SIZE).unwrap(),
        connection_limits: ConnectionLimits::default(),
        request_timeouts: RequestTimeouts::default(),
        message_limits: communication::MessageLimits::default(),
        topics: vec![a_topic()],
        ..Default::default()
    }
}

/// What the connections themselves refuse in a configuration, when that is
/// why it was rejected.
pub fn communication_refusal(
    result: Result<(), QuicServerConfigError>,
) -> Option<ServerCommunicationConfigError> {
    match result {
        Err(QuicServerConfigError::Communication(refusal)) => Some(refusal),
        _ => None,
    }
}

/// The connection limit a configuration breaks, when that is why it was
/// rejected.
pub fn connection_limits_refusal(
    result: Result<(), QuicServerConfigError>,
) -> Option<ConnectionLimitsError> {
    match communication_refusal(result) {
        Some(ServerCommunicationConfigError::ConnectionLimits(refusal)) => Some(refusal),
        _ => None,
    }
}

pub fn a_topic() -> TopicConfig {
    TopicConfig {
        topic_id: TopicId(1),
        max_pending_messages: NonZeroUsize::new(MAILBOX_CAPACITY).unwrap(),
    }
}

pub fn message_limits(limit: usize) -> communication::MessageLimits {
    communication::MessageLimits::new(NonZeroUsize::new(limit).unwrap())
}

pub fn codec_for(limits: communication::MessageLimits) -> FrameCodec {
    FrameCodec::new(NonZeroUsize::new(limits.max_message_bytes()).unwrap())
}

pub fn minimum_frame_length() -> usize {
    let mut encoded = Vec::new();
    FrameCodec::default()
        .encode_into(a_maximum_permission_request(), &mut encoded)
        .unwrap();
    encoded.len()
}

pub fn a_maximum_permission_request() -> Frame<'static> {
    Frame {
        request_id: RequestId(u64::MAX),
        packet: Packet::GrantPublication(PublicationPermission {
            client_id: ClientId(u64::MAX),
            topic_id: protocol::TopicId(u32::MAX),
        }),
    }
}

pub fn maximum_client_subscription_requests() -> [Frame<'static>; 2] {
    let target = ClientSubscription {
        client_id: ClientId(u64::MAX),
        topic_id: protocol::TopicId(u32::MAX),
    };
    [
        Packet::SubscribeClient(target),
        Packet::UnsubscribeClient(target),
    ]
    .map(|packet| Frame {
        request_id: RequestId(u64::MAX),
        packet,
    })
}

pub fn a_tls_config() -> quic::ServerConfig {
    trusted_tls().0
}

fn trusted_tls() -> (quic::ServerConfig, quic::ClientConfig) {
    let identity = tls_fixtures::SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let certificate = identity.certificate;
    let server =
        quic::tls::server_config_from_pem(certificate.as_bytes(), identity.private_key.as_bytes())
            .unwrap();
    let client = quic::tls::client_config_from_pem(certificate.as_bytes()).unwrap();
    (server, client)
}

pub fn loopback_address() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

pub fn a_datagram() -> bytes::Bytes {
    bytes::Bytes::from_static(b"first")
}

pub async fn a_connection() -> ConfiguredConnection {
    connect_with_settings(a_config(), quic::TransportConfig::default()).await
}

pub async fn a_connection_with_custom_idle_timeout() -> ConfiguredConnection {
    let mut transport = quic::TransportConfig::default();
    transport.max_idle_timeout(Some(CUSTOM_IDLE_TIMEOUT.try_into().unwrap()));
    connect_with_settings(a_config(), transport).await
}

pub async fn a_connection_with_custom_datagram_receive_budget() -> ConfiguredConnection {
    let mut config = a_config();
    config.connection_limits.datagram_receive_buffer_bytes =
        NonZeroUsize::new(CUSTOM_DATAGRAM_RECEIVE_BYTES).unwrap();
    connect_with_settings(config, quic::TransportConfig::default()).await
}

async fn connect_with_settings(
    config: QuicServerConfig,
    transport: quic::TransportConfig,
) -> ConfiguredConnection {
    let (mut server_tls, client_tls) = trusted_tls();
    server_tls.transport_config(Arc::new(transport));
    let server = crate::QuicServer::bind(loopback_address(), server_tls, config).unwrap();
    let mut client_endpoint = quic::Endpoint::client(loopback_address()).unwrap();
    client_endpoint.set_default_client_config(client_tls);
    let connecting = client_endpoint
        .connect(server.local_addr().unwrap(), SERVER_NAME)
        .unwrap();
    let peer = within_timeout(connecting).await.unwrap();
    ConfiguredConnection {
        peer,
        server,
        client_endpoint,
    }
}

pub struct ConfiguredConnection {
    pub peer: quic::Connection,
    server: crate::QuicServer,
    client_endpoint: quic::Endpoint,
}

impl ConfiguredConnection {
    pub async fn close(self) {
        self.client_endpoint
            .close(0_u32.into(), b"fixture complete");
        within_timeout(self.server.shutdown()).await.unwrap();
        within_timeout(self.client_endpoint.wait_idle()).await;
    }
}

pub async fn is_pending(operation: impl Future) -> bool {
    let mut operation = pin!(operation);
    poll_fn(|context| Poll::Ready(operation.as_mut().poll(context).is_pending())).await
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the fixture operation completed")
}
