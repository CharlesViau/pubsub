use super::outbound::a_shared_delivery_encoder;
use crate::request_handler::{BrokerPorts, BrokerRequestHandler};
use broker::{BrokerHandle, ClientId};
use communication::{MessageLimits, RequestProcessor};

pub type BrokerRequestProcessor =
    RequestProcessor<BrokerRequestHandler<BrokerHandle, BrokerHandle>>;

pub fn request_processor(handle: BrokerHandle, client_id: ClientId) -> BrokerRequestProcessor {
    RequestProcessor::new(
        BrokerRequestHandler::new(
            BrokerPorts::new(handle.clone(), handle),
            client_id,
            a_shared_delivery_encoder(),
        ),
        MessageLimits::default(),
    )
}
