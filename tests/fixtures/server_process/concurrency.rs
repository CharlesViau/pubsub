use super::{ServerProcess, a_payload, a_topic};
use communication::RelayConnection;
use communication::quic::TransportConfig;
use std::sync::Arc;
use tokio::sync::Barrier;

const CONCURRENT_ROUNDS: usize = 6;
const ROUND_PARTICIPANTS: usize = 3;

pub fn concurrent_payloads() -> Vec<Vec<u8>> {
    std::iter::once(a_payload().to_vec())
        .chain((0..CONCURRENT_ROUNDS).map(round_payload))
        .collect()
}

impl ServerProcess {
    pub async fn exchange_while_clients_reconnect(&self) -> Vec<Vec<u8>> {
        let mut blocked = self.connect_blocked_subscriber().await;
        let mut subscriber = self.connect_subscriber().await;
        let mut publisher = self.connect().await;
        println!("SERVICE publisher CONNECTED");
        publish_message(&mut publisher, a_payload()).await;
        let first = receive_message(&mut subscriber).await;
        println!("SERVICE slow-subscriber RECEIVE_BLOCKED delivery-stream credit=0");
        let ready = Barrier::new(ROUND_PARTICIPANTS);
        let finished = Barrier::new(ROUND_PARTICIPANTS);

        let (_, received, _) = tokio::join!(
            publish_rounds(&mut publisher, &ready, &finished),
            receive_rounds(&mut subscriber, &ready, &finished),
            reconnect_each_round(self, &ready, &finished),
        );

        blocked.unsubscribe(a_topic()).await.unwrap();
        println!("SERVICE slow-subscriber UNSUBSCRIBED topic={}", a_topic().0);
        let (blocked_closed, publisher_closed, subscriber_closed) =
            tokio::join!(blocked.close(), publisher.close(), subscriber.close());
        blocked_closed.unwrap();
        publisher_closed.unwrap();
        subscriber_closed.unwrap();
        println!("SERVICE clients CLOSED: publisher, subscriber, slow-subscriber");
        std::iter::once(first).chain(received).collect()
    }

    async fn connect_blocked_subscriber(&self) -> RelayConnection {
        let mut config = self.connection_config.clone();
        let mut transport = TransportConfig::default();
        transport.max_concurrent_uni_streams(0_u32.into());
        config.transport_config(Arc::new(transport));
        let mut client = self.connect_with_config(config).await;
        println!("SERVICE slow-subscriber CONNECTED");
        client.subscribe(a_topic()).await.unwrap();
        println!("SERVICE slow-subscriber SUBSCRIBED topic={}", a_topic().0);
        client
    }

    async fn connect_subscriber(&self) -> RelayConnection {
        let mut client = self.connect().await;
        println!("SERVICE subscriber CONNECTED");
        client.subscribe(a_topic()).await.unwrap();
        println!("SERVICE subscriber SUBSCRIBED topic={}", a_topic().0);
        client
    }
}

async fn publish_rounds(publisher: &mut RelayConnection, ready: &Barrier, finished: &Barrier) {
    for round in 0..CONCURRENT_ROUNDS {
        ready.wait().await;
        publish_message(publisher, &round_payload(round)).await;
        finished.wait().await;
    }
}

async fn receive_rounds(
    subscriber: &mut RelayConnection,
    ready: &Barrier,
    finished: &Barrier,
) -> Vec<Vec<u8>> {
    let mut received = Vec::with_capacity(CONCURRENT_ROUNDS);
    for _ in 0..CONCURRENT_ROUNDS {
        ready.wait().await;
        received.push(receive_message(subscriber).await);
        finished.wait().await;
    }
    received
}

async fn reconnect_each_round(server: &ServerProcess, ready: &Barrier, finished: &Barrier) {
    for round in 0..CONCURRENT_ROUNDS {
        ready.wait().await;
        println!("SERVICE visitor CONNECTING round={}", round + 1);
        let mut client = server.connect().await;
        println!("SERVICE visitor CONNECTED round={}", round + 1);
        client.subscribe(a_topic()).await.unwrap();
        println!(
            "SERVICE visitor SUBSCRIBED round={} topic={}",
            round + 1,
            a_topic().0
        );
        client.close().await.unwrap();
        println!("SERVICE visitor DISCONNECTED round={}", round + 1);
        finished.wait().await;
    }
}

async fn publish_message(publisher: &mut RelayConnection, payload: &[u8]) {
    let topic = a_topic();
    publisher.publish(topic, payload).await.unwrap();
    println!(
        "SERVICE publisher ACCEPTED topic={} payload={:?}",
        topic.0,
        String::from_utf8_lossy(payload)
    );
}

async fn receive_message(subscriber: &mut RelayConnection) -> Vec<u8> {
    let delivery = subscriber.receive().await.unwrap();
    println!(
        "SERVICE subscriber RECEIVED topic={} payload={:?}",
        delivery.topic_id.0,
        String::from_utf8_lossy(delivery.payload)
    );
    delivery.payload.to_vec()
}

fn round_payload(round: usize) -> Vec<u8> {
    format!("concurrent publication {}", round + 1).into_bytes()
}
