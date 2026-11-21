use super::mapper;
use crate::Broker;
use crate::application::broker_task::{BrokerCommand, CommandInbox, ExecutableCommand};
use std::num::NonZeroUsize;
use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::sync::{mpsc, oneshot};

pub fn channel(capacity: NonZeroUsize) -> (BrokerHandle, TokioCommandInbox) {
    let (sender, receiver) = mpsc::channel(capacity.get());
    (
        BrokerHandle { commands: sender },
        TokioCommandInbox {
            commands: receiver,
            shutdown: None,
        },
    )
}

#[derive(Clone)]
pub struct BrokerHandle {
    commands: mpsc::Sender<Box<dyn ExecutableCommand>>,
}

impl BrokerHandle {
    pub async fn send<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<oneshot::Receiver<C::Output>, SendError<C>> {
        let Ok(permit) = self.commands.reserve().await else {
            return Err(SendError(command));
        };
        let (reply, response) = oneshot::channel();
        permit.send(Box::new(PendingCommand { command, reply }));
        Ok(response)
    }

    pub fn try_send<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<oneshot::Receiver<C::Output>, TrySendError<C>> {
        let (permit, command) = mapper::command_reservation(self.commands.try_reserve(), command)?;
        let (reply, response) = oneshot::channel();
        permit.send(Box::new(PendingCommand { command, reply }));
        Ok(response)
    }
}

pub struct TokioCommandInbox {
    commands: mpsc::Receiver<Box<dyn ExecutableCommand>>,
    shutdown: Option<oneshot::Receiver<()>>,
}

impl TokioCommandInbox {
    pub(super) fn shutdown_when(&mut self, signal: oneshot::Receiver<()>) {
        self.shutdown = Some(signal);
    }
}

impl CommandInbox for TokioCommandInbox {
    async fn receive(&mut self) -> Option<Box<dyn ExecutableCommand>> {
        if let Some(shutdown) = &mut self.shutdown {
            tokio::select! {
                biased;
                _ = shutdown => self.commands.close(),
                command = self.commands.recv() => return command,
            }
            self.shutdown = None;
        }
        self.commands.recv().await
    }
}

struct PendingCommand<C: BrokerCommand> {
    command: C,
    reply: oneshot::Sender<C::Output>,
}

impl<C: BrokerCommand> ExecutableCommand for PendingCommand<C> {
    fn execute(self: Box<Self>, broker: &mut Broker) {
        let _ = self.reply.send(self.command.execute(broker));
    }
}
