use super::client_connector::ClientConnector;
use super::subscriber::validate_sample;
use crate::config::Config;
use crate::measurement::LatencyHistogram;
use crate::progress::Activity;
use crate::schedule::Schedule;
use crate::topic_assignment::round_robin_topic;
use communication::{Delivery, Reliability, TopicId};
use std::fmt::Display;
use std::future::Future;
use std::time::{Duration, Instant};
use tokio::time::{sleep_until, timeout_at};

#[derive(Default)]
pub struct ChurnResult {
    pub id: usize,
    pub started: u64,
    pub completed: u64,
    pub stopped_at_end: u64,
    pub received: u64,
    pub latency: LatencyHistogram,
    pub failure: Option<String>,
}

#[derive(Clone, Copy)]
pub struct ChurnSettings {
    publishers: usize,
    topics: usize,
    payload_bytes: usize,
    interval: Duration,
}

impl ChurnSettings {
    pub fn new(config: &Config) -> Self {
        Self {
            publishers: config.publishers,
            topics: config.topics,
            payload_bytes: config.payload_bytes,
            interval: config.churn_interval,
        }
    }
}

pub async fn run(
    connector: ClientConnector,
    id: usize,
    settings: ChurnSettings,
    schedule: Schedule,
    activity: Activity,
) -> ChurnResult {
    let mut result = ChurnResult {
        id,
        ..ChurnResult::default()
    };
    let topic = round_robin_topic(id, settings.topics);
    sleep_until(schedule.epoch.into()).await;
    while Instant::now() < schedule.active_end() {
        let started = Instant::now();
        result.started += 1;
        match cycle(&connector, topic, settings, schedule, &mut result.received).await {
            Ok(true) => {
                result.completed += 1;
                result.latency.record(started.elapsed());
                activity.cycle_completed();
            }
            Ok(false) => {
                result.stopped_at_end += 1;
                break;
            }
            Err(error) => {
                result.failure = Some(error);
                activity.failed();
                break;
            }
        }
        let next = Instant::now()
            .checked_add(settings.interval)
            .unwrap_or(schedule.active_end())
            .min(schedule.active_end());
        sleep_until(next.into()).await;
    }
    result
}

async fn cycle(
    connector: &ClientConnector,
    topic: TopicId,
    settings: ChurnSettings,
    schedule: Schedule,
    received: &mut u64,
) -> Result<bool, String> {
    let deadline = schedule.drain_end();
    let mut client = stage(deadline, "connect", connector.connect(false)).await?;
    stage(deadline, "subscribe", client.subscribe(topic)).await?;
    let delivered = match timeout_at(schedule.active_end().into(), client.receive()).await {
        Ok(Ok(delivery)) => {
            validate_delivery(delivery, topic, settings, schedule, Instant::now())
                .map_err(|error| format!("receive: {error}"))?;
            *received += 1;
            true
        }
        Ok(Err(error)) => return Err(format!("receive: {error}")),
        Err(_) => false,
    };
    stage(deadline, "unsubscribe", client.unsubscribe(topic)).await?;
    stage(deadline, "close", client.close()).await?;
    Ok(delivered)
}

async fn stage<T, E: Display>(
    deadline: Instant,
    name: &str,
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, String> {
    timeout_at(deadline.into(), operation)
        .await
        .map_err(|_| format!("{name}: the cycle exceeded its drain deadline"))?
        .map_err(|error| format!("{name}: {error}"))
}

pub(crate) fn validate_delivery(
    delivery: Delivery<'_>,
    topic: TopicId,
    settings: ChurnSettings,
    schedule: Schedule,
    arrival: Instant,
) -> Result<(), String> {
    if delivery.topic_id != topic {
        return Err("delivery does not belong to the subscribed topic".into());
    }
    let elapsed = arrival
        .checked_duration_since(schedule.epoch)
        .ok_or("a delivery arrived before the common start time")?;
    let arrival_ns = u64::try_from(elapsed.as_nanos())
        .map_err(|_| "the delivery timestamp exceeds the u64 nanosecond range")?;
    let sample = validate_sample(delivery, settings.payload_bytes, arrival_ns, schedule)?;
    let expected = schedule.reliability(sample.sequence);
    if delivery.reliability != expected {
        return Err(match expected {
            Reliability::Reliable => "expected a reliable delivery",
            Reliability::Unreliable => "expected an unreliable delivery",
        }
        .into());
    }
    let publisher = usize::try_from(sample.publisher_id)
        .map_err(|_| "publisher identifier does not fit usize")?;
    if publisher >= settings.publishers {
        return Err("unknown publisher".into());
    }
    if round_robin_topic(publisher, settings.topics) != topic {
        return Err("publisher does not belong to the subscribed topic".into());
    }
    Ok(())
}
