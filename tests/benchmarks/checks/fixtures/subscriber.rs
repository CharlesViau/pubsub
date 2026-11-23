use crate::config::Config;
use crate::payload::{HEADER_BYTES, Payload};
use crate::progress::Activity;
use crate::schedule::Schedule;
use crate::workload::subscriber::{SubscriberMeasurements, SubscriberResult};
use communication::{Delivery, Reliability, TopicId};
use std::time::{Duration, Instant};

const TOPIC: TopicId = TopicId(1);
const PUBLISHER: usize = 0;
const PAYLOAD_BYTES: usize = HEADER_BYTES + 8;

pub const START: Duration = Duration::ZERO;
pub const DURING_WARMUP: Duration = Duration::from_millis(500);
pub const MEASUREMENT_START: Duration = Duration::from_secs(1);
pub const DURING_MEASUREMENT: Duration = Duration::from_millis(1500);
pub const MEASUREMENT_END: Duration = Duration::from_secs(2);
pub const DURING_DRAIN: Duration = Duration::from_millis(2500);

pub fn measurements_for(deliveries: &[(Duration, Duration)]) -> SubscriberResult {
    let config = a_config();
    let schedule = Schedule::new(&config, Instant::now());
    let mut measurements =
        SubscriberMeasurements::new(TOPIC, 1, 1, PAYLOAD_BYTES, schedule, Activity::default());
    let mut payload = Payload::new(PUBLISHER, PAYLOAD_BYTES);
    for (sequence, &(scheduled, arrival)) in deliveries.iter().enumerate() {
        let scheduled_ns = scheduled.as_nanos() as u64;
        let delivery = Delivery {
            topic_id: TOPIC,
            sender: communication::ClientId::RELAY,
            reliability: Reliability::Reliable,
            payload: payload.prepare(sequence as u64, scheduled_ns, scheduled_ns),
        };
        measurements
            .record(delivery, schedule.epoch + arrival)
            .unwrap();
    }
    measurements.finish(None)
}

pub fn an_unreliable_delivery_with_a_wrong_scheduled_timestamp()
-> (Result<(), String>, SubscriberResult) {
    let mut config = a_config();
    config.unreliable_percent = 100;
    let schedule = Schedule::new(&config, Instant::now());
    let mut measurements =
        SubscriberMeasurements::new(TOPIC, 1, 1, PAYLOAD_BYTES, schedule, Activity::default());
    let mut payload = Payload::new(PUBLISHER, PAYLOAD_BYTES);
    let delivery = Delivery {
        topic_id: TOPIC,
        sender: communication::ClientId::RELAY,
        reliability: Reliability::Unreliable,
        payload: payload.prepare(1, 0, MEASUREMENT_START.as_nanos() as u64),
    };

    let observed = measurements.record(delivery, schedule.epoch + DURING_MEASUREMENT);

    (observed, measurements.finish(None))
}

fn a_config() -> Config {
    Config::try_parse_from([
        "quic_load",
        "--publishers",
        "1",
        "--topics",
        "1",
        "--subscribers-per-topic",
        "1",
        "--rate",
        "1",
        "--warmup-secs",
        "1",
        "--duration-secs",
        "1",
        "--drain-timeout-secs",
        "1",
    ])
    .unwrap()
}
