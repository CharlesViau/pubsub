pub mod relay_group;

use ::authentication::{
    AuthenticatedIdentity, AuthenticationError, AuthenticationFuture, AuthenticationGateway,
};
use ::relay::{
    ConnectionLimits, PublishRateLimit, QuicServer, QuicServerConfig, RelayLimits,
    RelayMetricsSnapshot, TopicConfig,
};
use communication::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_optional_client_auth_from_pem,
};
use communication::quic::{self};
use communication::{
    ClientId, DisconnectReason, MessageLimits, PresenceEvent, RelayConnection,
    RelayConnectionConfig, TopicId,
};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tls_fixtures::SelfSignedIdentity;

pub const A_TOPIC: TopicId = TopicId(7);
pub const A_RUNTIME_TOPIC: TopicId = TopicId(4_000);
pub const A_PAYLOAD: &[u8] = b"an input from the game client";
pub const ISSUER: &str = "https://identity.example.test/realms/game";
pub const A_LONG_LIFETIME: Duration = Duration::from_secs(600);
const SERVER_NAME: &str = "localhost";
const CAPACITY: NonZeroUsize = NonZeroUsize::new(64).unwrap();
const MAILBOX_CAPACITY: NonZeroUsize = NonZeroUsize::new(1024).unwrap();
const MAX_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// An access token the test gateway accepts for `subject` during `lifetime`.
pub fn a_token(subject: &str, lifetime: Duration) -> String {
    format!("{subject}|{}", lifetime.as_millis())
}

struct TokenGateway;

impl AuthenticationGateway for TokenGateway {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            let (subject, lifetime) = token
                .split_once('|')
                .ok_or(AuthenticationError::InvalidToken)?;
            let lifetime = lifetime
                .parse()
                .map(Duration::from_millis)
                .map_err(|_| AuthenticationError::InvalidToken)?;
            AuthenticatedIdentity::new(ISSUER, subject, SystemTime::now() + lifetime)
        })
    }
}

pub fn a_relay() -> RelayBuilder {
    RelayBuilder {
        topics: vec![A_TOPIC],
        limits: RelayLimits::default(),
        connection_limits: ConnectionLimits::default(),
    }
}

pub struct RelayBuilder {
    topics: Vec<TopicId>,
    limits: RelayLimits,
    connection_limits: ConnectionLimits,
}

impl RelayBuilder {
    pub fn without_startup_topics(mut self) -> Self {
        self.topics.clear();
        self
    }

    pub fn with_player_publish_rate(mut self, per_second: u32, burst: u32) -> Self {
        self.limits.player_publish_rate = Some(PublishRateLimit {
            per_second: NonZeroU32::new(per_second).unwrap(),
            burst: NonZeroU32::new(burst).unwrap(),
        });
        self
    }

    pub fn with_reliable_lanes(mut self, lanes: usize) -> Self {
        self.limits.reliable_lanes = NonZeroUsize::new(lanes).unwrap();
        self
    }

    pub fn with_max_pending_connections(mut self, connections: usize) -> Self {
        self.limits.max_pending_connections = NonZeroUsize::new(connections);
        self
    }

    pub fn with_liveness(mut self, keep_alive: Option<Duration>, idle_timeout: Duration) -> Self {
        self.connection_limits.keep_alive_interval = keep_alive;
        self.connection_limits.idle_timeout = Some(idle_timeout);
        self
    }

    pub fn build(self) -> Relay {
        let identity = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
        let certificate = identity.certificate.as_bytes();
        let private_key = identity.private_key.as_bytes();
        let config = QuicServerConfig {
            authentication: Some(Arc::new(TokenGateway)),
            command_capacity: CAPACITY,
            client_mailbox_capacity: MAILBOX_CAPACITY,
            max_connections: MAX_CONNECTIONS,
            encoded_delivery_capacity: CAPACITY,
            delivery_batch_size: CAPACITY,
            connection_limits: self.connection_limits,
            request_timeouts: Default::default(),
            message_limits: MessageLimits::default(),
            limits: self.limits,
            topics: self
                .topics
                .into_iter()
                .map(|topic| TopicConfig {
                    topic_id: broker::TopicId(topic.0),
                    max_pending_messages: CAPACITY,
                })
                .collect(),
        };
        let server = QuicServer::bind(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            server_config_with_optional_client_auth_from_pem(certificate, private_key, certificate)
                .unwrap(),
            config,
        )
        .unwrap();
        Relay {
            server,
            service_config: client_config_with_identity_from_pem(
                certificate,
                certificate,
                private_key,
            )
            .unwrap(),
            player_config: client_config_from_pem(certificate).unwrap(),
        }
    }
}

pub struct Relay {
    server: QuicServer,
    service_config: quic::ClientConfig,
    player_config: quic::ClientConfig,
}

impl Relay {
    /// Connects a game server, which the relay recognises by its certificate.
    pub async fn service(&self) -> RelayConnection {
        self.connect(self.service_config.clone(), None).await
    }

    /// Connects a game server that lets the relay open only `streams`
    /// delivery streams towards it.
    pub async fn service_accepting_streams(&self, streams: u32) -> RelayConnection {
        let mut transport = quic::TransportConfig::default();
        transport.max_concurrent_uni_streams(streams.into());
        let mut tls = self.service_config.clone();
        tls.transport_config(Arc::new(transport));
        self.connect(tls, None).await
    }

    /// Connects a game client holding a long-lived token for `subject`.
    pub async fn player(&self, subject: &str) -> RelayConnection {
        self.player_with_token(&a_token(subject, A_LONG_LIFETIME))
            .await
    }

    pub async fn player_with_token(&self, token: &str) -> RelayConnection {
        self.connect(self.player_config.clone(), Some(token)).await
    }

    /// Whether a game client for `subject` gets in right now.
    pub async fn admits_player(&self, subject: &str) -> Option<RelayConnection> {
        let token = a_token(subject, A_LONG_LIFETIME);
        self.try_connect(self.player_config.clone(), Some(&token))
            .await
    }

    /// Completes the handshake as a game client would, then stays silent.
    /// The connection lasts until the returned handle is closed or dropped.
    pub async fn a_connection_that_never_authenticates(&self) -> quic::Connection {
        let mut endpoint =
            quic::Endpoint::client(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        endpoint.set_default_client_config(self.player_config.clone());
        let connecting = endpoint
            .connect(self.server.local_addr().unwrap(), SERVER_NAME)
            .unwrap();
        complete(connecting).await.unwrap()
    }

    async fn connect(&self, tls: quic::ClientConfig, token: Option<&str>) -> RelayConnection {
        self.try_connect(tls, token)
            .await
            .expect("the relay admits the connection")
    }

    async fn try_connect(
        &self,
        tls: quic::ClientConfig,
        token: Option<&str>,
    ) -> Option<RelayConnection> {
        let mut config =
            RelayConnectionConfig::new(self.server.local_addr().unwrap(), SERVER_NAME, tls);
        if let Some(token) = token {
            config = config.with_access_token(token);
        }
        complete(RelayConnection::connect(config)).await.ok()
    }

    /// What the relay has counted so far.
    pub fn totals(&self) -> RelayMetricsSnapshot {
        self.server.metrics().snapshot()
    }

    /// Stops the relay while its clients are still connected to it.
    pub async fn stop(self) {
        complete(self.server.shutdown()).await.unwrap();
    }

    pub async fn close(self, clients: impl IntoIterator<Item = RelayConnection>) {
        for client in clients {
            let _ = complete(client.close()).await;
        }
        complete(self.server.shutdown()).await.unwrap();
    }
}

/// The largest payload a client can put in one reliable publication to
/// [`A_TOPIC`]: with one more byte the request no longer fits in a frame.
/// Its delivery also names the sender, so it does not fit.
pub fn the_largest_payload_a_publication_can_carry() -> Vec<u8> {
    the_largest_payload_fitting(|payload| {
        protocol::Packet::Publish(protocol::Publish {
            topic_id: A_TOPIC,
            reliability: protocol::Reliability::Reliable,
            payload,
        })
    })
}

/// The largest payload a service can send to `recipient` in one reliable
/// direct message. Its delivery names the direct topic and the sender, so
/// it does not fit.
pub fn the_largest_payload_a_direct_message_can_carry(recipient: ClientId) -> Vec<u8> {
    the_largest_payload_fitting(|payload| {
        protocol::Packet::SendToClient(protocol::DirectMessage {
            client_id: recipient,
            reliability: protocol::Reliability::Reliable,
            payload,
        })
    })
}

/// Sized for the first requests of a connection, whose identifiers take one
/// byte.
fn the_largest_payload_fitting(
    request: impl for<'a> Fn(&'a [u8]) -> protocol::Packet<'a>,
) -> Vec<u8> {
    let fits_in_a_frame = |payload: &[u8]| {
        let frame = protocol::Frame {
            request_id: protocol::RequestId(1),
            packet: request(payload),
        };
        protocol::FrameCodec::default()
            .encode_into(frame, &mut Vec::new())
            .is_ok()
    };
    let mut payload = vec![0; MessageLimits::default().max_message_bytes()];
    while !fits_in_a_frame(&payload) {
        payload.pop();
    }
    payload
}

pub fn id_of(player: &RelayConnection) -> ClientId {
    player
        .client_id()
        .expect("an authenticated player knows its client ID")
}

/// A presence event detached from the delivery that carried it.
#[derive(Debug, PartialEq, Eq)]
pub enum Presence {
    Connected {
        client_id: ClientId,
        issuer: String,
        subject: String,
    },
    Disconnected {
        client_id: ClientId,
        reason: DisconnectReason,
    },
}

pub fn connected(client_id: ClientId, subject: &str) -> Presence {
    Presence::Connected {
        client_id,
        issuer: ISSUER.into(),
        subject: subject.into(),
    }
}

/// Receives the next delivery and reads it as a relay presence event.
pub async fn next_presence(service: &mut RelayConnection) -> Presence {
    let delivery = complete(service.receive()).await.unwrap();
    assert_eq!(
        (delivery.topic_id, delivery.sender),
        (TopicId::PRESENCE, ClientId::RELAY),
        "presence events come from the relay on the presence topic"
    );
    presence_in(delivery.payload)
}

/// Reads the payload of a presence delivery.
pub fn presence_in(payload: &[u8]) -> Presence {
    match PresenceEvent::decode(payload).unwrap() {
        PresenceEvent::Connected(client) => Presence::Connected {
            client_id: client.client_id,
            issuer: client.issuer.into(),
            subject: client.subject.into(),
        },
        PresenceEvent::Disconnected { client_id, reason } => {
            Presence::Disconnected { client_id, reason }
        }
    }
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the exchange with the relay completed before its deadline")
}
