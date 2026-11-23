//! A service asking the relay to disconnect a client, against a broker
//! holding that service and two players.

pub use super::publication_permissions::{
    PermissionExchangeOutcome as ServiceExchangeOutcome,
    a_permission_exchange as a_paused_service_exchange, a_permission_reply as a_service_reply,
};
use super::{BrokerRequestProcessor, a_request_id, a_response_buffer, request_processor};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::support::complete;
use crate::fixtures::client::a_client_id;
use crate::fixtures::publication_permissions::{SERVICE, a_controlled_broker};
use broker::{Broker, RunningBroker};
use protocol::{Frame, FrameCodec, Packet};

/// The service asks for the player of the exchange to be disconnected.
pub fn a_disconnect_request() -> Packet<'static> {
    Packet::DisconnectClient(protocol::ClientId(a_client_id().0))
}

/// The service asks for itself, which is not a player, to be disconnected.
pub fn a_request_to_disconnect_a_service() -> Packet<'static> {
    Packet::DisconnectClient(protocol::ClientId(SERVICE.0))
}

/// The service's request handler in front of a broker that is running, so
/// requests are answered. The paused exchange is for the cases where they
/// are not: a full queue, a closed broker, a lost reply.
pub fn a_service_exchange() -> ServiceExchange {
    let running = a_broker_task()
        .with_broker(a_controlled_broker())
        .build_running();
    ServiceExchange {
        handler: request_processor(running.handle().clone(), SERVICE),
        running,
    }
}

pub struct ServiceExchange {
    handler: BrokerRequestProcessor,
    running: RunningBroker,
}

impl ServiceExchange {
    pub async fn handle(&self, packet: Packet<'static>) -> ServiceExchangeOutcome {
        let mut input = Vec::new();
        FrameCodec::default()
            .encode_into(
                Frame {
                    request_id: a_request_id(),
                    packet,
                },
                &mut input,
            )
            .expect("the request fits a frame");
        let mut output = a_response_buffer();
        let handled = complete(self.handler.handle_next(&input, &mut output)).await;
        (Ok(handled.map(|request| request.consumed)), output)
    }

    pub async fn finish(self) -> Broker {
        drop(self.handler);
        complete(self.running.shutdown()).await
    }
}
