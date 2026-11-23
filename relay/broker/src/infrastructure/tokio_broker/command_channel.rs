use super::submission_mapping;
use crate::Broker;
use crate::{BrokerCommand, CommandInbox, ExecutableCommand};
use std::num::NonZeroUsize;
use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::sync::{mpsc, oneshot};

pub fn channel(capacity: NonZeroUsize) -> (BrokerHandle, TokioCommandInbox) {
    let (command_sender, command_receiver) = mpsc::channel(capacity.get());
    (
        BrokerHandle { command_sender },
        TokioCommandInbox {
            command_receiver,
            shutdown_receiver: None,
        },
    )
}

#[derive(Clone)]
pub struct BrokerHandle {
    command_sender: mpsc::Sender<Box<dyn ExecutableCommand>>,
}

impl BrokerHandle {
    pub async fn send<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<oneshot::Receiver<C::Output>, SendError<C>> {
        let Ok(permit) = self.command_sender.reserve().await else {
            return Err(SendError(command));
        };
        let (reply_sender, reply_receiver) = oneshot::channel();
        permit.send(Box::new(PendingCommand {
            command,
            reply_sender,
        }));
        Ok(reply_receiver)
    }

    pub fn try_send<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<oneshot::Receiver<C::Output>, TrySendError<C>> {
        let (permit, command) =
            submission_mapping::command_reservation(self.command_sender.try_reserve(), command)?;
        let (reply_sender, reply_receiver) = oneshot::channel();
        permit.send(Box::new(PendingCommand {
            command,
            reply_sender,
        }));
        Ok(reply_receiver)
    }
}

pub struct TokioCommandInbox {
    command_receiver: mpsc::Receiver<Box<dyn ExecutableCommand>>,
    shutdown_receiver: Option<oneshot::Receiver<()>>,
}

impl TokioCommandInbox {
    pub(super) fn shutdown_when(&mut self, shutdown_receiver: oneshot::Receiver<()>) {
        self.shutdown_receiver = Some(shutdown_receiver);
    }
}

impl CommandInbox for TokioCommandInbox {
    async fn receive(&mut self) -> Option<Box<dyn ExecutableCommand>> {
        if let Some(shutdown_receiver) = &mut self.shutdown_receiver {
            tokio::select! {
                biased;
                _ = shutdown_receiver => self.command_receiver.close(),
                command = self.command_receiver.recv() => return command,
            }
            self.shutdown_receiver = None;
        }
        self.command_receiver.recv().await
    }
}

struct PendingCommand<C: BrokerCommand> {
    command: C,
    reply_sender: oneshot::Sender<C::Output>,
}

impl<C: BrokerCommand> ExecutableCommand for PendingCommand<C> {
    fn execute(self: Box<Self>, broker: &mut Broker) {
        let _ = self.reply_sender.send(self.command.execute(broker));
    }
}
