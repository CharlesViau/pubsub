use std::collections::VecDeque;
use std::sync::Arc;

use crate::domain::message::Message;

#[derive(Default)]
pub struct Mailbox {
    pending: VecDeque<Arc<Message>>,
}

impl Mailbox {
    pub fn enqueue(&mut self, message: Arc<Message>) {
        self.pending.push_back(message);
    }

    pub fn dequeue(&mut self) -> Option<Arc<Message>> {
        self.pending.pop_front()
    }
}
