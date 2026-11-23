mod dispatch;

use crate::domain::client::ClientId;
use crate::domain::message::Message;
pub(crate) use dispatch::Dispatch;
use std::collections::{HashSet, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopicId(pub u32);

pub(crate) struct Topic {
    pending_messages: VecDeque<Message>,
    subscriber_ids: HashSet<ClientId>,
    max_pending_messages: usize,
}

impl Topic {
    pub(crate) fn new(max_pending_messages: usize) -> Self {
        Self {
            pending_messages: VecDeque::new(),
            subscriber_ids: HashSet::new(),
            max_pending_messages,
        }
    }

    pub(crate) fn enqueue(&mut self, message: Message) -> Result<(), Message> {
        if self.pending_messages.len() >= self.max_pending_messages {
            return Err(message);
        }

        self.pending_messages.push_back(message);
        Ok(())
    }

    pub(crate) fn dequeue(&mut self) -> Option<Message> {
        self.pending_messages.pop_front()
    }

    pub(crate) fn add_subscriber(&mut self, client_id: ClientId) -> bool {
        self.subscriber_ids.insert(client_id)
    }

    pub(crate) fn subscriber_ids(&self) -> impl Iterator<Item = ClientId> + '_ {
        self.subscriber_ids.iter().copied()
    }

    pub(crate) fn take_next_dispatch(&mut self) -> Option<Dispatch> {
        let message = self.dequeue()?;
        let recipient_ids = self.subscriber_ids().collect();

        Some(Dispatch {
            message,
            recipient_ids,
        })
    }

    pub(crate) fn remove_subscriber(&mut self, client_id: ClientId) -> bool {
        self.subscriber_ids.remove(&client_id)
    }
}
