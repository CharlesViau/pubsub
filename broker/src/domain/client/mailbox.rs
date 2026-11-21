use std::collections::VecDeque;
use std::sync::Arc;

use crate::domain::message::Message;

pub struct Mailbox {
    pending_messages: VecDeque<Arc<Message>>,
    max_pending_messages: usize,
}

impl Mailbox {
    pub fn new(max_pending_messages: usize) -> Self {
        Self {
            pending_messages: VecDeque::new(),
            max_pending_messages,
        }
    }

    pub fn enqueue(&mut self, message: Arc<Message>) -> Result<(), Arc<Message>> {
        if self.pending_messages.len() >= self.max_pending_messages {
            return Err(message);
        }

        self.pending_messages.push_back(message);
        Ok(())
    }

    pub fn dequeue(&mut self) -> Option<Arc<Message>> {
        self.pending_messages.pop_front()
    }
}
