use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;

use super::{DeliveryBatch, DeliveryReceipt, InvalidDeliveryReceipt};
use crate::domain::message::{Message, Reliability};

pub(crate) struct Mailbox {
    pending_messages: VecDeque<Arc<Message>>,
    max_pending_messages: usize,
    identity: Arc<()>,
    reserved_messages: usize,
}

impl Mailbox {
    pub(crate) fn new(max_pending_messages: usize) -> Self {
        Self {
            pending_messages: VecDeque::new(),
            max_pending_messages,
            identity: Arc::new(()),
            reserved_messages: 0,
        }
    }

    pub(crate) fn enqueue(&mut self, message: Arc<Message>) -> Result<bool, Arc<Message>> {
        let notification_required = self.pending_messages.is_empty() && self.reserved_messages == 0;
        if !self.has_capacity()
            && (message.reliability() != Reliability::Reliable || !self.evict_oldest_unreliable())
        {
            return Err(message);
        }

        self.pending_messages.push_back(message);
        Ok(notification_required)
    }

    fn evict_oldest_unreliable(&mut self) -> bool {
        let Some(index) = self
            .pending_messages
            .iter()
            .position(|message| message.reliability() == Reliability::Unreliable)
        else {
            return false;
        };
        self.pending_messages.remove(index);
        true
    }

    pub(crate) fn dequeue(&mut self) -> Option<Arc<Message>> {
        self.pending_messages.pop_front()
    }

    pub(crate) fn next_delivery_batch(
        &mut self,
        completed: Option<DeliveryReceipt>,
        max_messages: NonZeroUsize,
    ) -> Result<Option<DeliveryBatch>, InvalidDeliveryReceipt> {
        self.complete_delivery(completed)?;
        let count = self.pending_messages.len().min(max_messages.get());
        if count == 0 {
            return Ok(None);
        }
        self.reserved_messages = count;
        Ok(Some(DeliveryBatch {
            messages: self.pending_messages.drain(..count).collect(),
            receipt: DeliveryReceipt {
                mailbox_identity: Arc::clone(&self.identity),
                reserved_messages: count,
                connection: None,
            },
        }))
    }

    fn has_capacity(&self) -> bool {
        let pending = self.pending_messages.len();
        pending < self.max_pending_messages
            && self.reserved_messages <= self.max_pending_messages - pending
    }

    fn complete_delivery(
        &mut self,
        completed: Option<DeliveryReceipt>,
    ) -> Result<(), InvalidDeliveryReceipt> {
        let Some(mut receipt) = completed else {
            return (self.reserved_messages == 0)
                .then_some(())
                .ok_or(InvalidDeliveryReceipt);
        };
        if !Arc::ptr_eq(&self.identity, &receipt.mailbox_identity)
            || receipt.reserved_messages != self.reserved_messages
        {
            return Err(InvalidDeliveryReceipt);
        }
        receipt.connection = None;
        self.reserved_messages = 0;
        Ok(())
    }
}
