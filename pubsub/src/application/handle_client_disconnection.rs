use crate::domain::broker::Broker;
use crate::domain::client::ClientId;
use crate::domain::relay::Relay;

pub fn handle_client_disconnection(broker: &mut Broker, relay: &mut Relay, client_id: ClientId) {
    broker.unsubscribe_from_all_topics(client_id);
    relay.on_client_disconnected(client_id);
}
