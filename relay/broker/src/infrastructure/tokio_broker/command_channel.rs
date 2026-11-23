use super::submission_mapping;
use crate::Broker;
use crate::{BrokerCommand, CommandInbox, ExecutableCommand};
use std::num::NonZeroUsize;
use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::sync::{mpsc, oneshot};

/// Creates the broker's two inboxes, each holding up to `capacity` commands.
///
/// Requests (publications, subscriptions, permissions) and delivery work
/// (connections collecting their pending messages) travel on separate queues
/// that the broker serves in turn. A burst of either kind therefore cannot
/// occupy the slots the other needs: publishers are not turned away because
/// subscribers are draining, and subscribers keep draining while publishers
/// flood.
pub fn channel(capacity: NonZeroUsize) -> (BrokerHandle, TokioCommandInbox) {
    let (command_sender, command_receiver) = mpsc::channel(capacity.get());
    let (delivery_sender, delivery_receiver) = mpsc::channel(capacity.get());
    (
        BrokerHandle {
            command_sender,
            delivery_sender,
        },
        TokioCommandInbox {
            command_receiver: Some(command_receiver),
            delivery_receiver: Some(delivery_receiver),
            shutdown_receiver: None,
        },
    )
}

#[derive(Clone)]
pub struct BrokerHandle {
    command_sender: mpsc::Sender<Box<dyn ExecutableCommand>>,
    delivery_sender: mpsc::Sender<Box<dyn ExecutableCommand>>,
}

impl BrokerHandle {
    /// Submits delivery work on its own queue, waiting for a free slot there
    /// without competing with requests.
    pub async fn send_delivery<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<oneshot::Receiver<C::Output>, SendError<C>> {
        let Ok(permit) = self.delivery_sender.reserve().await else {
            return Err(SendError(command));
        };
        let (reply_sender, reply_receiver) = oneshot::channel();
        permit.send(Box::new(PendingCommand {
            command,
            reply_sender,
        }));
        Ok(reply_receiver)
    }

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

type CommandReceiver = mpsc::Receiver<Box<dyn ExecutableCommand>>;

/// A queue is dropped (`None`) once it is closed and empty.
pub struct TokioCommandInbox {
    command_receiver: Option<CommandReceiver>,
    delivery_receiver: Option<CommandReceiver>,
    shutdown_receiver: Option<oneshot::Receiver<()>>,
}

impl TokioCommandInbox {
    pub(super) fn shutdown_when(&mut self, shutdown_receiver: oneshot::Receiver<()>) {
        self.shutdown_receiver = Some(shutdown_receiver);
    }

    /// Stops admitting commands; those already queued are still served.
    fn close(&mut self) {
        for receiver in [&mut self.command_receiver, &mut self.delivery_receiver]
            .into_iter()
            .flatten()
        {
            receiver.close();
        }
    }
}

enum Received {
    Shutdown,
    Request(Option<Box<dyn ExecutableCommand>>),
    Delivery(Option<Box<dyn ExecutableCommand>>),
}

impl CommandInbox for TokioCommandInbox {
    async fn receive(&mut self) -> Option<Box<dyn ExecutableCommand>> {
        loop {
            if self.command_receiver.is_none() && self.delivery_receiver.is_none() {
                return None;
            }
            match self.next().await {
                Received::Shutdown => {
                    self.shutdown_receiver = None;
                    self.close();
                }
                Received::Request(Some(command)) | Received::Delivery(Some(command)) => {
                    return Some(command);
                }
                Received::Request(None) => self.command_receiver = None,
                Received::Delivery(None) => self.delivery_receiver = None,
            }
        }
    }
}

impl TokioCommandInbox {
    /// Waits for shutdown first, then for whichever queue has work. When both
    /// have work the choice is random, so neither queue starves the other.
    async fn next(&mut self) -> Received {
        let Self {
            command_receiver,
            delivery_receiver,
            shutdown_receiver,
        } = self;
        let queued = async {
            tokio::select! {
                command = receive_from(command_receiver), if command_receiver.is_some() => {
                    Received::Request(command)
                }
                command = receive_from(delivery_receiver), if delivery_receiver.is_some() => {
                    Received::Delivery(command)
                }
            }
        };
        match shutdown_receiver {
            Some(shutdown) => tokio::select! {
                biased;
                _ = shutdown => Received::Shutdown,
                received = queued => received,
            },
            None => queued.await,
        }
    }
}

async fn receive_from(
    receiver: &mut Option<CommandReceiver>,
) -> Option<Box<dyn ExecutableCommand>> {
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => None,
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
