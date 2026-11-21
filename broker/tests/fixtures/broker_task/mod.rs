pub mod commands;
pub mod support;

use super::broker::{BrokerBuilder, a_broker, an_empty_broker};
use super::client::a_client_id;
use super::topic::{a_topic_id, capacity_for_one_message};
use broker::application::broker_task::{BrokerTask, Subscribe};
use broker::infrastructure::tokio_broker::{
    BrokerHandle, RunningBroker, TokioCommandInbox, channel,
};
use std::num::NonZeroUsize;

pub fn a_broker_task() -> BrokerTaskBuilder {
    BrokerTaskBuilder::default()
}

pub fn an_empty_broker_task() -> BrokerTaskBuilder {
    a_broker_task().with_broker(an_empty_broker())
}

pub fn a_full_subscription_channel() -> (BrokerHandle, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task()
        .with_command_capacity(capacity_for_one_message())
        .build();
    let _response = handle
        .try_send(Subscribe {
            client_id: a_client_id(),
            topic_id: a_topic_id(),
        })
        .expect("the fixture has command capacity");
    (handle, task)
}

pub struct BrokerTaskBuilder {
    broker: BrokerBuilder,
    command_capacity: NonZeroUsize,
}

impl Default for BrokerTaskBuilder {
    fn default() -> Self {
        Self {
            broker: a_broker(),
            command_capacity: NonZeroUsize::new(16).expect("default capacity is positive"),
        }
    }
}

impl BrokerTaskBuilder {
    pub fn without_messages(mut self) -> Self {
        self.broker = self.broker.without_messages();
        self
    }

    pub fn without_dispatched_messages(mut self) -> Self {
        self.broker = self.broker.without_dispatched_messages();
        self
    }

    pub fn with_broker(mut self, broker: BrokerBuilder) -> Self {
        self.broker = broker;
        self
    }

    pub fn with_command_capacity(mut self, command_capacity: usize) -> Self {
        self.command_capacity =
            NonZeroUsize::new(command_capacity).expect("command capacity must be positive");
        self
    }

    pub fn build(self) -> (BrokerHandle, BrokerTask<TokioCommandInbox>) {
        let (handle, inbox) = channel(self.command_capacity);
        (handle, BrokerTask::new(self.broker.build(), inbox))
    }

    pub fn build_running(self) -> RunningBroker {
        RunningBroker::start(self.broker.build(), self.command_capacity)
    }
}
