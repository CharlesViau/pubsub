use super::{BrokerHandle, BrokerJoinError, channel};
use crate::Broker;
use crate::BrokerTask;
use std::num::NonZeroUsize;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub struct RunningBroker {
    handle: BrokerHandle,
    broker_task: Option<JoinHandle<Broker>>,
    shutdown_sender: oneshot::Sender<()>,
}

impl RunningBroker {
    pub fn start(broker: Broker, command_capacity: NonZeroUsize) -> Self {
        let (handle, mut inbox) = channel(command_capacity);
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        inbox.shutdown_when(shutdown_receiver);
        let task = BrokerTask::new(broker, inbox);
        Self {
            handle,
            broker_task: Some(tokio::spawn(task.run())),
            shutdown_sender,
        }
    }

    pub fn handle(&self) -> &BrokerHandle {
        &self.handle
    }

    pub async fn wait(&mut self) -> Result<Broker, BrokerJoinError> {
        let broker_task = self
            .broker_task
            .as_mut()
            .ok_or(BrokerJoinError::AlreadyJoined)?;
        let result = broker_task.await;
        self.broker_task = None;
        result.map_err(BrokerJoinError::from)
    }

    pub async fn shutdown(self) -> Result<Broker, BrokerJoinError> {
        let Self {
            handle,
            broker_task,
            shutdown_sender,
        } = self;
        let _ = shutdown_sender.send(());
        drop(handle);
        let broker_task = broker_task.ok_or(BrokerJoinError::AlreadyJoined)?;
        broker_task.await.map_err(BrokerJoinError::from)
    }
}
