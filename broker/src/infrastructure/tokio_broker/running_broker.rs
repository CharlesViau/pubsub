use super::{BrokerHandle, BrokerJoinError, channel};
use crate::Broker;
use crate::application::broker_task::BrokerTask;
use std::num::NonZeroUsize;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub struct RunningBroker {
    handle: BrokerHandle,
    running: Option<JoinHandle<Broker>>,
    shutdown: oneshot::Sender<()>,
}

impl RunningBroker {
    pub fn start(broker: Broker, command_capacity: NonZeroUsize) -> Self {
        let (handle, mut inbox) = channel(command_capacity);
        let (shutdown, signal) = oneshot::channel();
        inbox.shutdown_when(signal);
        let task = BrokerTask::new(broker, inbox);
        Self {
            handle,
            running: Some(tokio::spawn(task.run())),
            shutdown,
        }
    }

    pub fn handle(&self) -> &BrokerHandle {
        &self.handle
    }

    pub async fn wait(&mut self) -> Result<Broker, BrokerJoinError> {
        let running = self
            .running
            .as_mut()
            .ok_or(BrokerJoinError::AlreadyJoined)?;
        let result = running.await;
        self.running = None;
        result.map_err(BrokerJoinError::from)
    }

    pub async fn shutdown(self) -> Result<Broker, BrokerJoinError> {
        let Self {
            handle,
            running,
            shutdown,
        } = self;
        let _ = shutdown.send(());
        drop(handle);
        let running = running.ok_or(BrokerJoinError::AlreadyJoined)?;
        running.await.map_err(BrokerJoinError::from)
    }
}
