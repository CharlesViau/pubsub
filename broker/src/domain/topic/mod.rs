mod dispatch;

use crate::domain::client::ClientId;
use crate::domain::message::Message;
pub use dispatch::Dispatch;
use std::collections::{HashSet, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopicId(pub u32);

pub struct Topic {
    pending_messages: VecDeque<Message>,
    subscribers: HashSet<ClientId>,
    max_pending_messages: usize,
}

impl Topic {
    pub fn new(max_pending_messages: usize) -> Self {
        Self {
            pending_messages: VecDeque::new(),
            subscribers: HashSet::new(),
            max_pending_messages,
        }
    }

    pub fn enqueue(&mut self, message: Message) -> Result<(), Message> {
        if self.pending_messages.len() >= self.max_pending_messages {
            return Err(message);
        }

        self.pending_messages.push_back(message);
        Ok(())
    }

    pub fn dequeue(&mut self) -> Option<Message> {
        self.pending_messages.pop_front()
    }

    pub fn add_subscriber(&mut self, client_id: ClientId) -> bool {
        self.subscribers.insert(client_id)
    }

    pub fn subscriber_ids(&self) -> impl Iterator<Item = ClientId> + '_ {
        self.subscribers.iter().copied()
    }

    pub fn take_next_dispatch(&mut self) -> Option<Dispatch> {
        let message = self.dequeue()?;
        let recipient_ids = self.subscriber_ids().collect();

        Some(Dispatch {
            message,
            recipient_ids,
        })
    }

    pub fn remove_subscriber(&mut self, client_id: ClientId) -> bool {
        self.subscribers.remove(&client_id)
    }
}
