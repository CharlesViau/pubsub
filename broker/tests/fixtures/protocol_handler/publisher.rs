use crate::fixtures::broker::a_broker;
use broker::Broker;
use broker::application::broker_task::{BrokerCommand, Publish};
use broker::application::publisher::{MessagePublisher, PublishResult, PublishSubmissionError};
use broker::domain::client::ClientId;
use broker::domain::message::Message;
use std::future::{Future, ready};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

pub fn an_in_memory_publisher() -> InMemoryPublisher {
    InMemoryPublisher {
        broker: Arc::new(Mutex::new(a_broker().without_messages().build())),
    }
}

#[derive(Clone)]
pub struct InMemoryPublisher {
    broker: Arc<Mutex<Broker>>,
}

impl MessagePublisher for InMemoryPublisher {
    fn publish(
        &self,
        message: Message,
    ) -> impl Future<Output = Result<PublishResult, PublishSubmissionError>> + Send {
        let result = {
            let mut broker = self.broker.lock().expect("the fixture broker is available");
            Publish { message }.execute(&mut broker)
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
