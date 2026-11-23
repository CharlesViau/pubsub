use crate::request_handler::BrokerRequestHandler;
use broker::{BrokerHandle, ClientId};
use communication::{MessageLimits, RequestProcessor};

pub type BrokerRequestProcessor =
    RequestProcessor<BrokerRequestHandler<BrokerHandle, BrokerHandle>>;

pub fn request_processor(handle: BrokerHandle, client_id: ClientId) -> BrokerRequestProcessor {
    RequestProcessor::new(
        BrokerRequestHandler::new(
            handle.clone(),
            handle.clone(),
            handle.clone(),
            handle.clone(),
            handle,
            client_id,
        ),
        MessageLimits::default(),
    )
}
