mod dispatch;

use crate::domain::client::ClientId;
use crate::message::Message;
pub use dispatch::Dispatch;
use std::collections::{HashSet, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopicId(pub u32);

#[derive(Default)]
pub struct Topic {
    inbox: VecDeque<Message>,
    subscribers: HashSet<ClientId>,
}

impl Topic {
    pub fn enqueue(&mut self, message: Message) {
        self.inbox.push_back(message);
    }

    pub fn dequeue(&mut self) -> Option<Message> {
        self.inbox.pop_front()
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
