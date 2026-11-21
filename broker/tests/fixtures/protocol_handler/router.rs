use super::subscriptions::a_subscribe_request;
use super::{a_publish_request, another_request_id};
use crate::fixtures::broker::a_broker;
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::client::a_client_id;
use broker::infrastructure::protocol_handler::RequestHandler;
use broker::infrastructure::tokio_broker::{BrokerHandle, RunningBroker};
use protocol::FrameCodec;

pub fn a_request_handler() -> (RequestHandler<BrokerHandle, BrokerHandle>, RunningBroker) {
    let running = a_broker_task()
        .with_broker(a_broker().without_messages().without_subscriptions())
        .build_running();
    let handler = RequestHandler::new(
        running.handle().clone(),
        running.handle().clone(),
        a_client_id(),
        FrameCodec::default(),
    );
    (handler, running)
}
pub fn a_subscription_followed_by_a_publication() -> Vec<u8> {
    [
        a_subscribe_request().build(),
        a_publish_request()
            .with_request_id(another_request_id())
            .build(),
    ]
    .concat()
}
