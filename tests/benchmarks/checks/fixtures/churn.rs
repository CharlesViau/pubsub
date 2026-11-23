use crate::config::Config;
use crate::payload::{HEADER_BYTES, Payload};
use crate::progress::Activity;
use crate::schedule::Schedule;
use crate::workload::churn::{ChurnResult, ChurnSettings, run, validate_delivery};
use crate::workload::network::Network;
use communication::{Delivery, Reliability, TopicId};
use std::time::{Duration, Instant};

const SUBSCRIBED_TOPIC: TopicId = TopicId(1);
const FIRST_PUBLISHER: usize = 0;
const PUBLISHERS: usize = 2;
const TOPICS: usize = 2;
const PAYLOAD_BYTES: usize = HEADER_BYTES + 8;
const LATER_SEQUENCE: u64 = 17;
const SCHEDULED_NS: u64 = 850_000_000;
const SENT_NS: u64 = SCHEDULED_NS + 100;
const ARRIVAL_NS: u64 = SENT_NS + 100;

pub const ANOTHER_TOPIC: TopicId = TopicId(2);
pub const ANOTHER_TOPICS_PUBLISHER: usize = 1;
pub const UNKNOWN_PUBLISHER: usize = PUBLISHERS;

pub fn a_concurrent_churn_config() -> Config {
    Config::try_parse_from([
        "quic_load",
        "--publishers",
        "1",
        "--topics",
        "1",
        "--subscribers-per-topic",
        "1",
        "--rate",
        "20",
        "--duration-secs",
        "1",
        "--warmup-secs",
        "0",
        "--drain-timeout-secs",
        "1",
        "--churn-clients",
        "2",
        "--churn-interval-ms",
        "50",
    ])
    .unwrap()
}

pub async fn run_without_publications() -> ChurnResult {
    let config = a_concurrent_churn_config();
    let network = Network::bind(&config).await.unwrap();
    let schedule = Schedule::new(&config, Instant::now());

    let result = run(
        network.connector(),
        FIRST_PUBLISHER,
        ChurnSettings::new(&config),
        schedule,
        Activity::default(),
    )
    .await;
    network.shutdown().await.unwrap();
    result
}

pub fn a_churn_delivery() -> ChurnDelivery {
    ChurnDelivery {
        bytes: encoded_payload(FIRST_PUBLISHER, SENT_NS),
        topic: SUBSCRIBED_TOPIC,
        reliability: Reliability::Reliable,
    }
}

pub struct ChurnDelivery {
    bytes: Vec<u8>,
    topic: TopicId,
    reliability: Reliability,
}

impl ChurnDelivery {
    pub fn with_corrupted_body(mut self) -> Self {
        self.bytes[HEADER_BYTES] ^= 1;
        self
    }

    pub fn with_topic(mut self, topic: TopicId) -> Self {
        self.topic = topic;
        self
    }

    pub fn with_publisher(mut self, publisher: usize) -> Self {
        self.bytes = encoded_payload(publisher, SENT_NS);
        self
    }

    pub fn with_unreliable_delivery(mut self) -> Self {
        self.reliability = Reliability::Unreliable;
        self
    }

    pub fn with_a_future_timestamp(mut self) -> Self {
        self.bytes = encoded_payload(FIRST_PUBLISHER, ARRIVAL_NS + 1);
        self
    }

    pub fn validate(&self) -> Result<(), String> {
        let mut config = a_concurrent_churn_config();
        config.publishers = PUBLISHERS;
        config.topics = TOPICS;
        config.payload_bytes = PAYLOAD_BYTES;
        let schedule = Schedule::new(&config, Instant::now());
        let settings = ChurnSettings::new(&config);
        validate_delivery(
            Delivery {
                topic_id: self.topic,
                sender: communication::ClientId::RELAY,
                reliability: self.reliability,
                payload: &self.bytes,
            },
            SUBSCRIBED_TOPIC,
            settings,
            schedule,
            schedule.epoch + Duration::from_nanos(ARRIVAL_NS),
        )
    }
}

fn encoded_payload(publisher: usize, sent_ns: u64) -> Vec<u8> {
    Payload::new(publisher, PAYLOAD_BYTES)
        .prepare(LATER_SEQUENCE, SCHEDULED_NS, sent_ns)
        .to_vec()
}
