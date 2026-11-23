use crate::measurement::LatencyHistogram;
use crate::payload::{self, Sample};
use crate::progress::Activity;
use crate::schedule::Schedule;
use crate::verification::SequenceTracker;
use communication::{Delivery, Reliability, TopicId};
use communication::{ReceiveError, RelayConnection};
use std::time::{Duration, Instant};
use tokio::time::{Instant as TokioInstant, timeout_at};

pub struct SubscriberResult {
    pub topic: TopicId,
    pub reliable: DeliveryMeasurements,
    pub unreliable: DeliveryMeasurements,
    pub failure: Option<String>,
}

#[derive(Default)]
pub struct DeliveryMeasurements {
    pub received: Vec<u64>,
    pub measured_deliveries: u64,
    pub window_deliveries: u64,
    pub window_arrivals: u64,
    pub send_latency: LatencyHistogram,
    pub scheduled_latency: LatencyHistogram,
}

impl DeliveryMeasurements {
    fn record(&mut self, sample: Sample, elapsed: Duration, arrival_ns: u64, schedule: Schedule) {
        if schedule.measured(elapsed) {
            self.window_arrivals += 1;
        }
        if !schedule.measured(Duration::from_nanos(sample.scheduled_ns)) {
            return;
        }
        self.measured_deliveries += 1;
        if elapsed < schedule.active {
            self.window_deliveries += 1;
        }
        self.send_latency
            .record(Duration::from_nanos(arrival_ns - sample.sent_ns));
        self.scheduled_latency
            .record(Duration::from_nanos(arrival_ns - sample.scheduled_ns));
    }
}

pub enum SlowResult {
    ResynchronizationRequired,
    NotTriggered,
    Failed(String),
}

pub async fn receive(
    client: &mut RelayConnection,
    topic: TopicId,
    publishers: usize,
    topics: usize,
    payload_bytes: usize,
    schedule: Schedule,
    activity: Activity,
) -> SubscriberResult {
    let mut measurements =
        SubscriberMeasurements::new(topic, publishers, topics, payload_bytes, schedule, activity);
    let failure = measurements.collect(client).await.err();
    measurements.finish(failure)
}

pub async fn observe_slow(client: &mut RelayConnection, schedule: Schedule) -> SlowResult {
    let deadline = TokioInstant::from_std(schedule.drain_end());
    match timeout_at(deadline, client.receive()).await {
        Ok(Err(ReceiveError::ResynchronizationRequired)) => SlowResult::ResynchronizationRequired,
        Err(_) => SlowResult::NotTriggered,
        Ok(Ok(_)) => SlowResult::Failed("a zero-credit subscriber received a delivery".into()),
        Ok(Err(error)) => SlowResult::Failed(error.to_string()),
    }
}

pub(crate) struct SubscriberMeasurements {
    sequences: SequenceTracker,
    result: SubscriberResult,
    payload_bytes: usize,
    schedule: Schedule,
    activity: Activity,
}

impl SubscriberMeasurements {
    pub(crate) fn new(
        topic: TopicId,
        publishers: usize,
        topics: usize,
        payload_bytes: usize,
        schedule: Schedule,
        activity: Activity,
    ) -> Self {
        Self {
            sequences: SequenceTracker::new(
                publishers,
                topics,
                topic,
                schedule.profile(),
                schedule.total_publications(),
            ),
            result: SubscriberResult {
                topic,
                reliable: DeliveryMeasurements::default(),
                unreliable: DeliveryMeasurements::default(),
                failure: None,
            },
            payload_bytes,
            schedule,
            activity,
        }
    }

    async fn collect(&mut self, client: &mut RelayConnection) -> Result<(), String> {
        let deadline = self.schedule.drain_end();
        while Instant::now() < deadline {
            let received = timeout_at(TokioInstant::from_std(deadline), client.receive()).await;
            let arrival = Instant::now();
            if arrival >= deadline {
                break;
            }
            match received {
                Ok(Ok(delivery)) => self.record(delivery, arrival)?,
                Ok(Err(error)) => return Err(error.to_string()),
                Err(_) => break,
            }
        }
        Ok(())
    }

    pub(crate) fn record(
        &mut self,
        delivery: Delivery<'_>,
        arrival: Instant,
    ) -> Result<(), String> {
        let elapsed = arrival
            .checked_duration_since(self.schedule.epoch)
            .ok_or("a delivery arrived before the common start time")?;
        let arrival_ns = u64::try_from(elapsed.as_nanos())
            .map_err(|_| "the delivery timestamp exceeds the u64 nanosecond range")?;
        let sample = validate_sample(delivery, self.payload_bytes, arrival_ns, self.schedule)?;
        self.sequences.observe(
            sample.publisher_id,
            sample.sequence,
            delivery.topic_id,
            delivery.reliability,
        )?;
        self.activity.received();
        let measurements = match delivery.reliability {
            Reliability::Reliable => &mut self.result.reliable,
            Reliability::Unreliable => &mut self.result.unreliable,
        };
        measurements.record(sample, elapsed, arrival_ns, self.schedule);
        Ok(())
    }

    pub(crate) fn finish(mut self, failure: Option<String>) -> SubscriberResult {
        if failure.is_some() {
            self.activity.failed();
        }
        self.result.reliable.received = self.sequences.received().to_vec();
        self.result.unreliable.received = self.sequences.unreliable_received().to_vec();
        self.result.failure = failure;
        self.result
    }
}

pub(super) fn validate_sample(
    delivery: Delivery<'_>,
    expected_bytes: usize,
    arrival_ns: u64,
    schedule: Schedule,
) -> Result<Sample, String> {
    if delivery.payload.len() != expected_bytes {
        return Err(format!(
            "expected {expected_bytes} payload bytes, received {}",
            delivery.payload.len()
        ));
    }
    let sample = payload::decode(delivery.payload)?;
    if !payload::validate_body(delivery.payload, sample.publisher_id) {
        return Err("the delivery payload body is corrupted".into());
    }
    if sample.scheduled_ns > sample.sent_ns {
        return Err("a publication was sent before its scheduled time".into());
    }
    if sample.sent_ns > arrival_ns {
        return Err("a publication timestamp is later than its delivery".into());
    }
    if sample.sequence >= schedule.total_publications() {
        return Err("the publication sequence is outside the publication plan".into());
    }
    if u128::from(sample.scheduled_ns) != schedule.offset(sample.sequence).as_nanos() {
        return Err("the scheduled timestamp does not match the publication sequence".into());
    }
    Ok(sample)
}
