use pubsub::domain::client::ClientId;
use pubsub::domain::relay::Relay;

pub fn an_empty_relay() -> Relay {
    Relay::default()
}

pub fn a_relay() -> RelayBuilder {
    RelayBuilder::default()
}

#[derive(Default)]
pub struct RelayBuilder {
    relay: Relay,
}

impl RelayBuilder {
    pub fn with_connected_client(mut self, client_id: ClientId) -> Self {
        self.relay.on_client_connected(client_id);
        self
    }

    pub fn build(self) -> Relay {
        self.relay
    }
}
