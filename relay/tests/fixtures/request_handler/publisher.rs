use crate::fixtures::broker::a_service_broker;
use crate::fixtures::client::a_client_id;
use crate::request_handler::BrokerRequestHandler;
use broker::commands::RequestPublish;
use broker::{
    Broker, BrokerCommand, BrokerHandle, ClientId, Message, PublicationRequester,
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

pub fn an_in_memory_request_processor(
    publisher: InMemoryPublisher,
) -> RequestProcessor<BrokerRequestHandler<InMemoryPublisher, BrokerHandle>> {
    let (controls, inbox) = channel(NonZeroUsize::MIN);
    drop(inbox);
    RequestProcessor::new(
        BrokerRequestHandler::new(
            publisher,
            controls.clone(),
            controls.clone(),
            controls.clone(),
            controls,
            a_client_id(),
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
