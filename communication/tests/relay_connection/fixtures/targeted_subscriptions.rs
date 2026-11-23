use super::concurrency::close_clients;
use super::{TestServer, a_test_server, within_timeout};
use communication::{RelayConnection, RequestError};
use protocol::{ClientId, SubscriptionRejection, TopicId};

pub fn a_targeted_subscription_exchange() -> TargetedSubscriptionBuilder {
    TargetedSubscriptionBuilder {
        subscriptions: Vec::new(),
    }
}

pub fn missing_client_id() -> ClientId {
    ClientId(u64::MAX)
}

pub fn subscription_outcome(result: Result<(), RequestError>) -> Result<(), SubscriptionRejection> {
    match result {
        Ok(()) => Ok(()),
        Err(RequestError::SubscriptionRejected(reason)) => Err(reason),
        Err(error) => panic!("unexpected targeted-subscription error: {error}"),
    }
}

pub struct TargetedSubscriptionBuilder {
    subscriptions: Vec<TopicId>,
}

impl TargetedSubscriptionBuilder {
    pub fn with_subscription(mut self, topic: TopicId) -> Self {
        self.subscriptions.push(topic);
        self
    }

    pub async fn build(self) -> TargetedSubscriptionExchange {
        let server = a_test_server().with_player_authentication().build();
        let mut service = server.connect().await;
        let player = server.connect_player().await;
        let player_id = player.client_id().unwrap();
        for topic in self.subscriptions {
            service.subscribe_client(player_id, topic).await.unwrap();
        }
        TargetedSubscriptionExchange {
            server,
            service,
            player,
            player_id,
        }
    }
}

pub struct TargetedSubscriptionExchange {
    server: TestServer,
    pub service: RelayConnection,
    pub player: RelayConnection,
    pub player_id: ClientId,
}

impl TargetedSubscriptionExchange {
    pub async fn subscribe_player(&mut self, topic: TopicId) -> Result<(), RequestError> {
        self.service.subscribe_client(self.player_id, topic).await
    }

    pub async fn unsubscribe_player(&mut self, topic: TopicId) -> Result<(), RequestError> {
        self.service.unsubscribe_client(self.player_id, topic).await
    }

    pub async fn publish(&mut self, topic: TopicId, payload: &[u8]) {
        within_timeout(self.service.publish(topic, payload))
            .await
            .unwrap();
    }

    pub async fn another_player(&self) -> RelayConnection {
        self.server.connect_player().await
    }

    pub async fn receive_player_delivery(&mut self) -> (TopicId, Vec<u8>) {
        let delivery = within_timeout(self.player.receive()).await.unwrap();
        (delivery.topic_id, delivery.payload.to_vec())
    }

    pub async fn close(self) {
        close_clients([self.service, self.player]).await;
        self.server.shutdown().await;
    }
}
