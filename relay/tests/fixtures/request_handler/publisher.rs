use super::outbound::a_shared_delivery_encoder;
use crate::fixtures::broker::a_service_broker;
use crate::fixtures::client::a_client_id;
use crate::request_handler::{BrokerPorts, BrokerRequestHandler};
use broker::commands::RequestPublish;
use broker::{
    Broker, BrokerCommand, BrokerHandle, ClientId, ClientRole, Message, PublicationRequester,
    PublishSubmissionError, RequestPublishResult, channel,
};
use communication::{MessageLimits, RequestProcessor};
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

pub fn an_in_memory_publisher() -> InMemoryPublisher {
    InMemoryPublisher {
        broker: Arc::new(Mutex::new(a_service_broker().without_messages().build())),
    }
}

/// A broker in which `service` may publish to the topic the fixture client
/// listens to.
pub fn an_in_memory_publisher_with_service(service: ClientId) -> InMemoryPublisher {
    let broker = a_service_broker()
        .with_client_role(service, ClientRole::Service)
        .without_messages()
        .build();
    InMemoryPublisher {
        broker: Arc::new(Mutex::new(broker)),
    }
}

pub fn an_in_memory_request_processor(
    publisher: InMemoryPublisher,
) -> RequestProcessor<BrokerRequestHandler<InMemoryPublisher, BrokerHandle>> {
    an_in_memory_request_processor_for(a_client_id(), publisher)
}

/// A processor for the requests of `client_id`.
pub fn an_in_memory_request_processor_for(
    client_id: ClientId,
    publisher: InMemoryPublisher,
) -> RequestProcessor<BrokerRequestHandler<InMemoryPublisher, BrokerHandle>> {
    let (controls, inbox) = channel(NonZeroUsize::MIN);
    drop(inbox);
    RequestProcessor::new(
        BrokerRequestHandler::new(
            BrokerPorts::new(publisher, controls),
            client_id,
            a_shared_delivery_encoder(),
        ),
        MessageLimits::default(),
    )
}

#[derive(Clone)]
pub struct InMemoryPublisher {
    broker: Arc<Mutex<Broker>>,
}

impl PublicationRequester for InMemoryPublisher {
    fn request_publish(
        &self,
        client_id: ClientId,
        message: Message,
    ) -> impl Future<Output = Result<RequestPublishResult, PublishSubmissionError>> + Send {
        let result = {
            let mut broker = self.broker.lock().expect("the fixture broker is available");
            RequestPublish { client_id, message }.execute(&mut broker)
        };
        ready(Ok(result))
    }
}

impl InMemoryPublisher {
    pub fn take_next_message_for_client(&self, client_id: ClientId) -> Option<Arc<Message>> {
        self.broker
            .lock()
            .expect("the fixture broker is available")
            .take_next_message_for_client(client_id)
            .expect("the fixture client is connected")
    }
}

pub fn complete_immediately<F: Future>(operation: F) -> F::Output {
    let mut operation = pin!(operation);
    let mut context = Context::from_waker(Waker::noop());
    match operation.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("the in-memory publisher completes without a runtime"),
    }
}
