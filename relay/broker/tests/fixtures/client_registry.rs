use super::client::a_client_id;
use super::message_builder::a_message;
use super::topic::capacity_for_two_messages;
use crate::fixtures::client_connection::an_open_connection;
use broker::domain::client::ClientId;
use broker::domain::client_registry::ClientRegistry;
use broker::domain::message::Message;
use std::collections::HashMap;
use std::sync::Arc;

pub fn a_client_registry() -> ClientRegistryBuilder {
    ClientRegistryBuilder::default()
}

pub struct ClientRegistryBuilder {
    clients: HashMap<ClientId, ClientFixture>,
}

impl Default for ClientRegistryBuilder {
    fn default() -> Self {
        Self {
            clients: HashMap::new(),
        }
        .with_connected_client(a_client_id())
    }
}

struct ClientFixture {
    max_pending_messages: usize,
    messages: Vec<Arc<Message>>,
}

impl Default for ClientFixture {
    fn default() -> Self {
        Self {
            max_pending_messages: capacity_for_two_messages(),
            messages: vec![a_message().build().into()],
        }
    }
}

impl ClientRegistryBuilder {
    pub fn with_connected_client(mut self, client_id: ClientId) -> Self {
        self.clients.entry(client_id).or_default();
        self
    }

    pub fn with_client_capacity(
        mut self,
        client_id: ClientId,
        max_pending_messages: usize,
    ) -> Self {
        self.clients
            .entry(client_id)
            .or_default()
            .max_pending_messages = max_pending_messages;
        self
    }

    pub fn with_queued_message(self, client_id: ClientId, message: Arc<Message>) -> Self {
        self.with_queued_messages(client_id, [message])
    }

    pub fn with_queued_messages(
        mut self,
        client_id: ClientId,
        messages: impl IntoIterator<Item = Arc<Message>>,
    ) -> Self {
        self.clients.entry(client_id).or_default().messages = messages.into_iter().collect();
        self
    }

    pub fn without_messages(self, client_id: ClientId) -> Self {
        self.with_queued_messages(client_id, [])
    }

    pub fn build(self) -> ClientRegistry {
        let mut registry = ClientRegistry::default();
        for (client_id, client) in self.clients {
            registry.connect(client_id, client.max_pending_messages, an_open_connection());
            for message in client.messages {
                registry
                    .queue_message_for_client(client_id, &message)
                    .expect("the fixture connected the client with capacity");
            }
        }
        registry
    }
}
