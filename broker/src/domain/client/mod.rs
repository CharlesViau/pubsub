mod mailbox;
pub use crate::domain::client::mailbox::Mailbox;
use crate::domain::message::Message;
use crate::domain::topic::TopicId;
use std::collections::HashSet;
use std::sync::Arc;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(pub u64);

pub struct Client {
    id: ClientId,
    mailbox: Option<Mailbox>,
    subscribed_topics: HashSet<TopicId>,
}

impl Client {
    pub fn new(id: ClientId, max_pending_messages: usize) -> Self {
        let mut client = Self::disconnected(id);
        client.connect(max_pending_messages);
        client
    }

    pub(crate) fn disconnected(id: ClientId) -> Self {
        Self {
            id,
            mailbox: None,
            subscribed_topics: HashSet::new(),
        }
    }

    pub(crate) fn connect(&mut self, max_pending_messages: usize) {
        self.mailbox
            .get_or_insert_with(|| Mailbox::new(max_pending_messages));
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.mailbox.is_some()
    }

    pub(crate) fn can_be_forgotten(&self) -> bool {
        self.mailbox.is_none() && self.subscribed_topics.is_empty()
    }

    pub fn id(&self) -> ClientId {
        self.id
    }

    pub fn queue_for_delivery(&mut self, message: Arc<Message>) -> Result<(), Arc<Message>> {
        let Some(mailbox) = self.mailbox.as_mut() else {
            return Err(message);
        };
        mailbox.enqueue(message)
    }

    pub fn take_next_message_for_delivery(&mut self) -> Option<Arc<Message>> {
        self.mailbox.as_mut()?.dequeue()
    }

    pub fn add_subscription(&mut self, topic_id: TopicId) -> bool {
        self.subscribed_topics.insert(topic_id)
    }

    pub fn remove_subscription(&mut self, topic_id: TopicId) -> bool {
        self.subscribed_topics.remove(&topic_id)
    }

    pub fn subscribed_topic_ids(&self) -> impl Iterator<Item = TopicId> + '_ {
        self.subscribed_topics.iter().copied()
    }
}
