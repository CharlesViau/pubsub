use super::message_builder::a_message;
use super::topic::capacity_for_two_messages;
use broker::domain::client::Mailbox;
use broker::domain::message::Message;
use std::sync::Arc;

pub fn a_mailbox() -> MailboxBuilder {
    MailboxBuilder::default()
}

pub struct MailboxBuilder {
    max_pending_messages: usize,
    messages: Vec<Arc<Message>>,
}

impl Default for MailboxBuilder {
    fn default() -> Self {
        Self {
            max_pending_messages: capacity_for_two_messages(),
            messages: vec![a_message().build().into()],
        }
    }
}

impl MailboxBuilder {
    pub fn with_capacity(mut self, max_pending_messages: usize) -> Self {
        self.max_pending_messages = max_pending_messages;
        self
    }

    pub fn with_message(self, message: Arc<Message>) -> Self {
        self.with_messages([message])
    }

    pub fn with_messages(mut self, messages: impl IntoIterator<Item = Arc<Message>>) -> Self {
        self.messages = messages.into_iter().collect();
        self
    }

    pub fn without_messages(self) -> Self {
        self.with_messages([])
    }

    pub fn build(self) -> Mailbox {
        let mut mailbox = Mailbox::new(self.max_pending_messages);
        for message in self.messages {
            mailbox.enqueue(message).expect("the fixture has capacity");
        }
        mailbox
    }
}
