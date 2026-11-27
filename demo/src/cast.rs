//! The cast: relays, and the players that connect to them.

use authentication::{
    AuthenticatedIdentity, AuthenticationError, AuthenticationFuture, AuthenticationGateway,
};
use communication::quic::ClientConfig;
use communication::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_optional_client_auth_from_pem,
};
use communication::{ClientId, RelayConnection, RelayConnectionConfig, RelayId, TopicId};
use relay::{QuicServer, QuicServerConfig, RelayMetricsSnapshot};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tls_fixtures::SelfSignedIdentity;

/// Why the demo could not go on.
pub type Problem = Box<dyn std::error::Error + Send + Sync>;

const SERVER_NAME: &str = "localhost";
const IDENTITY_PROVIDER: &str = "demo identity provider";
const TOKEN_LIFETIME: Duration = Duration::from_secs(3600);
/// How long the demo waits for an answer before it says something is wrong.
const PATIENCE: Duration = Duration::from_secs(5);
/// How long a player waits for a message that may never come.
const A_MOMENT: Duration = Duration::from_millis(400);

/// Stands in for the identity provider: a token is simply the player's name.
/// A real relay checks a signed token against an OpenID Connect issuer.
struct AnyNameIsWelcome;

impl AuthenticationGateway for AnyNameIsWelcome {
    fn authenticate<'a>(&'a self, access_token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            if access_token.is_empty() {
                return Err(AuthenticationError::InvalidToken);
            }
            AuthenticatedIdentity::new(
                IDENTITY_PROVIDER,
                access_token,
                SystemTime::now() + TOKEN_LIFETIME,
            )
        })
    }
}

pub struct Relay {
    pub name: &'static str,
    server: QuicServer,
    service_tls: ClientConfig,
    player_tls: ClientConfig,
}

impl Relay {
    /// Starts a relay on a free local port, with a certificate made for
    /// this run that both sides trust.
    pub fn start(name: &'static str) -> Result<Self, Problem> {
        let identity = SelfSignedIdentity::generate(SERVER_NAME)?;
        let certificate = identity.certificate.as_bytes();
        let private_key = identity.private_key.as_bytes();
        let settings = QuicServerConfig {
            authentication: Some(Arc::new(AnyNameIsWelcome)),
            ..QuicServerConfig::default()
        };
        let server = QuicServer::bind(
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            server_config_with_optional_client_auth_from_pem(
                certificate,
                private_key,
                certificate,
            )?,
            settings,
        )?;
        Ok(Self {
            name,
            server,
            service_tls: client_config_with_identity_from_pem(
                certificate,
                certificate,
                private_key,
            )?,
            player_tls: client_config_from_pem(certificate)?,
        })
    }

    pub fn address(&self) -> Result<SocketAddr, Problem> {
        Ok(self.server.local_addr()?)
    }

    /// Connects a service, which the relay recognises by its certificate.
    pub async fn admit_service(&self) -> Result<RelayConnection, Problem> {
        self.connect(self.service_tls.clone(), None).await
    }

    /// Connects a player, who shows a token and has no certificate.
    pub async fn admit_player(
        &self,
        name: &'static str,
        relay: RelayId,
    ) -> Result<Player, Problem> {
        let connection = self.connect(self.player_tls.clone(), Some(name)).await?;
        let id = connection
            .client_id()
            .ok_or("the relay gave the player no client number")?;
        Ok(Player {
            name,
            relay,
            id,
            connection,
        })
    }

    pub fn totals(&self) -> RelayMetricsSnapshot {
        self.server.metrics().snapshot()
    }

    pub async fn stop(self) -> Result<(), Problem> {
        soon("the relay to stop", self.server.shutdown()).await??;
        Ok(())
    }

    async fn connect(
        &self,
        tls: ClientConfig,
        token: Option<&str>,
    ) -> Result<RelayConnection, Problem> {
        let mut settings = RelayConnectionConfig::new(self.address()?, SERVER_NAME, tls);
        if let Some(token) = token {
            settings = settings.with_access_token(token);
        }
        Ok(soon(
            "the relay to admit a connection",
            RelayConnection::connect(settings),
        )
        .await??)
    }
}

pub struct Player {
    pub name: &'static str,
    /// The relay this player is connected to, as the zone server numbers it.
    pub relay: RelayId,
    /// The number that relay gave to this player's connection.
    pub id: ClientId,
    pub connection: RelayConnection,
}

/// What a player received, detached from the connection it arrived on.
pub struct Received {
    pub topic: TopicId,
    pub sender: ClientId,
    pub payload: Vec<u8>,
}

impl Player {
    /// The next message for this player, or `None` when a moment passes
    /// without one.
    pub async fn hears(&mut self) -> Result<Option<Received>, Problem> {
        let Ok(delivery) = tokio::time::timeout(A_MOMENT, self.connection.receive()).await else {
            return Ok(None);
        };
        let delivery = delivery?;
        Ok(Some(Received {
            topic: delivery.topic_id,
            sender: delivery.sender,
            payload: delivery.payload.to_vec(),
        }))
    }

    /// Why this player's connection ended, in the relay's words.
    pub async fn loses_the_connection(&mut self) -> Result<String, Problem> {
        match soon("the connection to end", self.connection.receive()).await? {
            Err(reason) => Ok(reason.to_string()),
            Ok(_) => Err("a message arrived where the end of the connection was expected".into()),
        }
    }
}

/// Waits for `operation`, but not for ever: a demo that hangs says nothing.
pub async fn soon<T>(what: &str, operation: impl Future<Output = T>) -> Result<T, Problem> {
    tokio::time::timeout(PATIENCE, operation)
        .await
        .map_err(|_| format!("gave up waiting for {what}").into())
}
