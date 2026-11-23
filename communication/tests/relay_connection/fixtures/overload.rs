use super::*;
use communication::RelayConnection;

const MAILBOX_CAPACITY: usize = 1;
const IN_FLIGHT_DELIVERIES: usize = 1;
const OVERFLOW_PUBLICATIONS: usize = MAILBOX_CAPACITY + IN_FLIGHT_DELIVERIES + 1;

pub fn overflow_payloads() -> Vec<Vec<u8>> {
    (0..OVERFLOW_PUBLICATIONS)
        .map(|sequence| vec![u8::try_from(sequence).unwrap()])
        .collect()
}

pub async fn an_overload_exchange() -> OverloadExchange {
    let server = a_test_server()
        .with_mailbox_capacity(MAILBOX_CAPACITY)
        .build();
    let mut lagging = server.connect_without_delivery_stream_credit().await;
    let mut healthy = server.connect().await;
    let publisher = server.connect().await;
    lagging.subscribe(a_topic_id()).await.unwrap();
    healthy.subscribe(a_topic_id()).await.unwrap();
    OverloadExchange {
        server,
        lagging,
        healthy,
        publisher,
    }
}

pub struct OverloadExchange {
    pub server: TestServer,
    pub lagging: RelayConnection,
    healthy: RelayConnection,
    publisher: RelayConnection,
}

impl OverloadExchange {
    pub async fn overflow_lagging_subscriber(&mut self) -> Vec<Vec<u8>> {
        let mut received = Vec::new();
        for payload in overflow_payloads() {
            self.publish(&payload).await;
            received.push(
                within_timeout(self.healthy.receive())
                    .await
                    .unwrap()
                    .payload
                    .to_vec(),
            );
        }
        received
    }

    pub async fn publish(&mut self, payload: &[u8]) {
        within_timeout(self.publisher.publish(a_topic_id(), payload))
            .await
            .unwrap();
    }

    pub async fn close(self) {
        self.lagging.close().await.unwrap();
        self.healthy.close().await.unwrap();
        self.publisher.close().await.unwrap();
        self.server.shutdown().await;
    }
}
