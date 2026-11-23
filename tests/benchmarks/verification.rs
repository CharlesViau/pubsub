use crate::topic_assignment::round_robin_topic;
use crate::traffic_profile::TrafficProfile;
use communication::{Reliability, TopicId};

pub struct SequenceTracker {
    received: Vec<u64>,
    unreliable_received: Vec<u64>,
    unreliable_seen: Vec<Vec<u64>>,
    profile: TrafficProfile,
    planned: u64,
    topics: usize,
    topic: TopicId,
}

impl SequenceTracker {
    pub fn new(
        publishers: usize,
        topics: usize,
        topic: TopicId,
        profile: TrafficProfile,
        planned: u64,
    ) -> Self {
        let words = usize::try_from(planned.div_ceil(u64::from(u64::BITS)))
            .expect("the configured tracking budget fits usize");
        let unreliable_seen = (0..publishers)
            .map(|publisher| {
                if profile.has_unreliable() && round_robin_topic(publisher, topics) == topic {
                    vec![0; words]
                } else {
                    Vec::new()
                }
            })
            .collect();
        Self {
            received: vec![0; publishers],
            unreliable_received: vec![0; publishers],
            unreliable_seen,
            profile,
            planned,
            topics,
            topic,
        }
    }

    pub fn observe(
        &mut self,
        publisher: u64,
        sequence: u64,
        topic: TopicId,
        reliability: Reliability,
    ) -> Result<(), String> {
        let publisher = usize::try_from(publisher).map_err(|_| "Publisher does not fit usize")?;
        if topic != self.topic || round_robin_topic(publisher, self.topics) != self.topic {
            return Err("Delivery does not belong to this topic".into());
        }
        let next = self
            .received
            .get_mut(publisher)
            .ok_or("Unknown publisher")?;
        if sequence >= self.planned {
            return Err("Delivery sequence is outside the publication plan".into());
        }
        if reliability != self.profile.reliability(sequence) {
            return Err("Delivery reliability does not match the configured profile".into());
        }
        if reliability == Reliability::Unreliable {
            let index = usize::try_from(sequence / u64::from(u64::BITS))
                .expect("the configured tracking budget fits usize");
            let mask = 1_u64 << (sequence % u64::from(u64::BITS));
            let word = &mut self.unreliable_seen[publisher][index];
            if *word & mask != 0 {
                return Err(format!(
                    "Publisher {publisher}: duplicate unreliable sequence {sequence}"
                ));
            }
            *word |= mask;
            self.unreliable_received[publisher] += 1;
            return Ok(());
        }
        let reliable_sequence = sequence - self.profile.unreliable_before(sequence);
        if reliable_sequence != *next {
            return Err(format!(
                "Publisher {publisher}: expected sequence {next}, received {sequence}"
            ));
        }
        *next += 1;
        Ok(())
    }

    pub fn received(&self) -> &[u64] {
        &self.received
    }

    pub fn unreliable_received(&self) -> &[u64] {
        &self.unreliable_received
    }
}
