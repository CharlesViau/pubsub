use crate::Broker;
use crate::application::broker_task::BrokerTask;
use crate::domain::client::ClientId;
use crate::domain::client_registry::DispatchReport;
use crate::domain::message::{Message, Reliability};
use crate::domain::topic::TopicId;
use crate::infrastructure::tokio_broker::{BrokerHandle, TokioCommandInbox, channel};
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

pub fn a_client_id() -> ClientId {
    ClientId(1)
}

pub fn a_full_client_id() -> ClientId {
    ClientId(2)
}

pub fn a_disconnected_client_id() -> ClientId {
    ClientId(3)
}

pub fn a_topic_id() -> TopicId {
    TopicId(1)
}

pub fn a_message() -> Message {
    Message {
        topic_id: a_topic_id(),
        reliability: Reliability::Reliable,
        payload: b"first".to_vec(),
    }
}

pub fn another_message() -> Message {
    Message {
        payload: b"second".to_vec(),
        ..a_message()
    }
}

pub fn a_report() -> DispatchReport {
    DispatchReport {
        message: Arc::new(a_message()),
        queued_client_ids: vec![a_client_id()],
        full_client_ids: vec![a_full_client_id()],
        disconnected_client_ids: vec![a_disconnected_client_id()],
    }
}

pub fn capacity_for_one() -> NonZeroUsize {
    NonZeroUsize::new(1).unwrap()
}

pub fn capacity_for_two() -> NonZeroUsize {
    NonZeroUsize::new(2).unwrap()
}

pub fn a_paused_broker() -> (BrokerHandle, BrokerTask<TokioCommandInbox>) {
    let mut broker = Broker::default();
    broker.register_topic(a_topic_id(), capacity_for_two().get());
    broker.connect(a_client_id(), capacity_for_two().get());
    broker.subscribe(a_client_id(), a_topic_id()).unwrap();
    let (handle, inbox) = channel(capacity_for_one());
    (handle, BrokerTask::new(broker, inbox))
}

pub async fn is_ready(operation: impl Future) -> bool {
    let mut operation = pin!(operation);
    poll_fn(|context| Poll::Ready(operation.as_mut().poll(context).is_ready())).await
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), operation)
        .await
        .expect("the fixture operation completed")
}
