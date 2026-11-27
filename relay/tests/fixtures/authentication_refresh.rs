use crate::fixtures::authentication::ACCESS_TOKEN;
use crate::fixtures::quic::{a_quic_exchange, within_timeout};
use authentication::{
    AuthenticatedIdentity, AuthenticationError, AuthenticationFuture, AuthenticationGateway,
};
use broker_fixtures::authentication::{ISSUER, SUBJECT};
use communication::{PresenceEvent, TopicId};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const REFRESHED_TOKEN: &str = "a-refreshed-player-token";

struct RefreshGateway {
    initial: AuthenticatedIdentity,
    renewed: AuthenticatedIdentity,
}

impl RefreshGateway {
    fn new() -> Self {
        let now = SystemTime::now();
        Self {
            initial: AuthenticatedIdentity::new(ISSUER, SUBJECT, now + Duration::from_secs(60))
                .unwrap(),
            renewed: AuthenticatedIdentity::new(ISSUER, SUBJECT, now + Duration::from_secs(600))
                .unwrap(),
        }
    }
}

impl AuthenticationGateway for RefreshGateway {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            match token {
                ACCESS_TOKEN => Ok(self.initial.clone()),
                REFRESHED_TOKEN => Ok(self.renewed.clone()),
                _ => Err(AuthenticationError::InvalidToken),
            }
        })
    }
}

pub async fn refreshed_presence_snapshot() -> (u64, u64) {
    let gateway = Arc::new(RefreshGateway::new());
    let expected = gateway
        .renewed
        .expires_at()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let exchange = a_quic_exchange().with_authentication(gateway).build().await;
    let mut player = exchange.connect_player_sdk().await;
    within_timeout(player.refresh_authentication(REFRESHED_TOKEN))
        .await
        .unwrap();
    let mut service = exchange.connect_sdk().await;
    within_timeout(service.subscribe(TopicId::PRESENCE))
        .await
        .unwrap();
    let observed = {
        let delivery = within_timeout(service.receive()).await.unwrap();
        match PresenceEvent::decode(delivery.payload).unwrap() {
            PresenceEvent::Connected(client) if Some(client.client_id) == player.client_id() => {
                client.expires_at_unix_seconds
            }
            event => panic!("expected the renewed player's snapshot, received {event:?}"),
        }
    };
    within_timeout(player.close()).await.unwrap();
    within_timeout(service.close()).await.unwrap();
    exchange.shutdown().await;
    (observed, expected)
}
