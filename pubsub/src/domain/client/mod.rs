mod mailbox;
use std::sync::Arc;
pub use crate::domain::client::mailbox::Mailbox;
use crate::domain::message::Message;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(pub u64);

pub struct Client {
    id: ClientId,
    mailbox: Mailbox,
}

impl Client {
    pub fn new(id: ClientId) -> Self {
        Self {
            id,
            mailbox: Mailbox::default(),
        }
    }

    pub fn id(&self) -> ClientId {
        self.id
    }

    pub fn queue_for_delivery(&mut self, message: Arc<Message>) {
        self.mailbox.enqueue(message);
    }

    pub fn take_next_message_for_delivery(&mut self) -> Option<Arc<Message>> {
        self.mailbox.dequeue()
    }
}
