use super::{BrokerRequestProcessor, a_publish_request, request_processor};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::publication_permissions::a_controlled_broker;
use crate::fixtures::topic::a_topic_id;
use broker::RunningBroker;
use protocol::{Reliability, RequestId};

pub fn an_ungranted_datagram_handler() -> (BrokerRequestProcessor, RunningBroker) {
    let running = a_broker_task()
        .with_broker(a_controlled_broker().with_subscription(another_client_id(), a_topic_id()))
        .build_running();
    let handler = request_processor(running.handle().clone(), a_client_id());
    (handler, running)
}

pub fn an_unreliable_publication_datagram() -> Vec<u8> {
    a_publish_request()
        .with_request_id(RequestId::UNSOLICITED)
        .with_reliability(Reliability::Unreliable)
        .build()
}
