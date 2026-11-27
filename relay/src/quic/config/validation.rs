use super::{QuicServerConfig, QuicServerConfigError};
use std::collections::HashSet;

impl QuicServerConfig {
    pub fn validate(&self) -> Result<(), QuicServerConfigError> {
        self.validate_broker_settings()?;
        self.communication_config().validate().map_err(Into::into)
    }

    pub(in crate::quic) fn validate_broker_settings(&self) -> Result<(), QuicServerConfigError> {
        self.validate_command_capacity()?;
        self.validate_pending_capacity()?;
        self.validate_topics()
    }

    fn validate_command_capacity(&self) -> Result<(), QuicServerConfigError> {
        let configured = self.command_capacity.get();
        let maximum = tokio::sync::Semaphore::MAX_PERMITS;
        if configured > maximum {
            return Err(QuicServerConfigError::CommandCapacityTooLarge {
                configured,
                maximum,
            });
        }
        Ok(())
    }

    fn validate_topics(&self) -> Result<(), QuicServerConfigError> {
        let mut topics = HashSet::with_capacity(self.topics.len());
        for topic in &self.topics {
            if communication::TopicId(topic.topic_id.0).is_reserved() {
                return Err(QuicServerConfigError::ReservedTopic(topic.topic_id));
            }
            if !topics.insert(topic.topic_id) {
                return Err(QuicServerConfigError::DuplicateTopic(topic.topic_id));
            }
        }
        if self.limits.reliable_lanes.get() > super::MAX_RELIABLE_LANES {
            return Err(QuicServerConfigError::TooManyReliableLanes {
                configured: self.limits.reliable_lanes.get(),
                maximum: super::MAX_RELIABLE_LANES,
            });
        }
        if self.topics.len() > self.limits.max_topics.get() {
            return Err(QuicServerConfigError::TooManyTopics {
                configured: self.topics.len(),
                maximum: self.limits.max_topics.get(),
            });
        }
        Ok(())
    }

    fn validate_pending_capacity(&self) -> Result<(), QuicServerConfigError> {
        let configured = self
            .limits
            .max_pending_connections
            .unwrap_or(self.max_connections)
            .get()
            .min(self.max_connections.get());
        let maximum = tokio::sync::Semaphore::MAX_PERMITS;
        if configured > maximum {
            return Err(QuicServerConfigError::PendingConnectionCapacityTooLarge {
                configured,
                maximum,
            });
        }
        Ok(())
    }
}
