use crate::measurement::LatencyHistogram;
use crate::progress::Activity;
use crate::{payload::Payload, schedule::Schedule};
use communication::RelayConnection;
use communication::{Reliability, TopicId};
use std::time::{Duration, Instant};
use tokio::time::sleep_until;

pub struct PublisherResult {
    pub id: usize,
    pub attempted: u64,
    pub accepted: u64,
    pub attempted_measured: u64,
    pub accepted_measured: u64,
    pub unreliable_attempted: u64,
    pub unreliable_attempted_measured: u64,
    pub unreliable_submitted: u64,
    pub unreliable_submitted_measured: u64,
    pub publish_ack_latency: LatencyHistogram,
    pub schedule_lateness: LatencyHistogram,
    pub failure: Option<String>,
}

impl PublisherResult {
    fn new(id: usize) -> Self {
        Self {
            id,
            attempted: 0,
            accepted: 0,
            attempted_measured: 0,
            accepted_measured: 0,
            unreliable_attempted: 0,
            unreliable_attempted_measured: 0,
            unreliable_submitted: 0,
            unreliable_submitted_measured: 0,
            publish_ack_latency: LatencyHistogram::default(),
            schedule_lateness: LatencyHistogram::default(),
            failure: None,
        }
    }

    fn record_attempt(&mut self, reliability: Reliability, measured: bool, lateness: Duration) {
        self.attempted += 1;
        self.attempted_measured += u64::from(measured);
        if reliability == Reliability::Unreliable {
            self.unreliable_attempted += 1;
            self.unreliable_attempted_measured += u64::from(measured);
        }
        if measured {
            self.schedule_lateness.record(lateness);
        }
    }

    fn record_acknowledgement(&mut self, measured: bool, latency: Duration) {
        self.accepted += 1;
        self.accepted_measured += u64::from(measured);
        if measured {
            self.publish_ack_latency.record(latency);
        }
    }

    fn record_datagram_submission(&mut self, measured: bool) {
        self.unreliable_submitted += 1;
        self.unreliable_submitted_measured += u64::from(measured);
    }
}

pub async fn publish(
    client: &mut RelayConnection,
    id: usize,
    topic: TopicId,
    payload_bytes: usize,
    schedule: Schedule,
    activity: Activity,
) -> PublisherResult {
    let mut result = PublisherResult::new(id);
    let mut payload = Payload::new(id, payload_bytes);
    for sequence in 0..schedule.total_publications() {
        let offset = schedule.offset(sequence);
        let scheduled = schedule.epoch + offset;
        sleep_until(scheduled.into()).await;
        let sent = Instant::now();
        if sent >= schedule.active_end() {
            break;
        }
        let measured = schedule.measured(offset);
        let bytes = payload.prepare(
            sequence,
            offset.as_nanos() as u64,
            sent.duration_since(schedule.epoch).as_nanos() as u64,
        );
        let reliability = schedule.reliability(sequence);
        result.record_attempt(reliability, measured, sent.duration_since(scheduled));
        match submit(client, topic, bytes, reliability).await {
            Ok(Some(ack_latency)) => {
                result.record_acknowledgement(measured, ack_latency);
                activity.published();
            }
            Ok(None) => {
                result.record_datagram_submission(measured);
                activity.submitted_unreliably();
            }
            Err(error) => {
                result.failure = Some(error);
                activity.failed();
                break;
            }
        }
    }
    result
}

async fn submit(
    client: &mut RelayConnection,
    topic: TopicId,
    payload: &[u8],
    reliability: Reliability,
) -> Result<Option<Duration>, String> {
    match reliability {
        Reliability::Reliable => {
            let started = Instant::now();
            client
                .publish(topic, payload)
                .await
                .map_err(|error| error.to_string())?;
            Ok(Some(started.elapsed()))
        }
        Reliability::Unreliable => {
            client
                .publish_unreliable(topic, payload)
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
    }
}
