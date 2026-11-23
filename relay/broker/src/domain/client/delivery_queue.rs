use super::{
    ClientConnection, ClientId, DeliveryBatch, DeliveryBatchError, DeliveryReceipt, Mailbox,
};
use crate::domain::message::Message;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A client's pending messages, shared between the broker, which adds to
/// them, and the client's connection, which collects them.
///
/// SPEED OVER PURITY: everything else in the broker is owned by one task and
/// needs no lock. If the mailbox were owned the same way, every connection
/// would have to ask the broker task for its messages and wait for the
/// answer, two round trips each time a recipient woke up, all queued behind
/// the publications the broker is routing. Sharing the mailbox behind a
/// mutex lets a connection collect its messages directly. The lock is held
/// only to push or pop, and only the broker and one connection ever take it.
#[derive(Clone)]
pub struct DeliveryQueue {
    shared: Arc<Shared>,
}

struct Shared {
    client_id: ClientId,
    connection: Arc<dyn ClientConnection>,
    /// `None` once the client has been disconnected.
    mailbox: Mutex<Option<Mailbox>>,
}

impl fmt::Debug for DeliveryQueue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeliveryQueue")
            .field("client_id", &self.shared.client_id)
            .finish_non_exhaustive()
    }
}

impl DeliveryQueue {
    pub(crate) fn new(
        client_id: ClientId,
        mailbox: Mailbox,
        connection: Arc<dyn ClientConnection>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                client_id,
                connection,
                mailbox: Mutex::new(Some(mailbox)),
            }),
        }
    }

    /// Confirms the previous batch as sent and collects the next one.
    ///
    /// The receipt of a batch must be handed back here before anything else
    /// is collected. A receipt that is dropped instead closes the connection
    /// so that the client knows to resynchronize.
    pub fn next_batch(
        &self,
        completed: Option<DeliveryReceipt>,
        max_messages: NonZeroUsize,
    ) -> Result<Option<DeliveryBatch>, DeliveryBatchError> {
        let not_connected = DeliveryBatchError::ClientNotConnected(self.shared.client_id);
        if !self.shared.connection.is_open() {
            return Err(not_connected);
        }
        let mut mailbox = self.mailbox();
        let mut batch = mailbox
            .as_mut()
            .ok_or(not_connected)?
            .next_delivery_batch(completed, max_messages)?;
        if let Some(batch) = &mut batch {
            batch.receipt.connection = Some(Arc::clone(&self.shared.connection));
        }
        Ok(batch)
    }

    /// Adds a message. Returns whether the connection must be told that
    /// messages are waiting, or the message itself when there is no room.
    pub(crate) fn enqueue(&self, message: Arc<Message>) -> Result<bool, Arc<Message>> {
        match self.mailbox().as_mut() {
            Some(mailbox) => mailbox.enqueue(message),
            None => Err(message),
        }
    }

    pub(crate) fn dequeue(&self) -> Option<Arc<Message>> {
        self.mailbox().as_mut()?.dequeue()
    }

    /// Discards what is pending and refuses any further collection.
    pub(crate) fn close(&self) {
        *self.mailbox() = None;
    }

    fn mailbox(&self) -> MutexGuard<'_, Option<Mailbox>> {
        self.shared
            .mailbox
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}
