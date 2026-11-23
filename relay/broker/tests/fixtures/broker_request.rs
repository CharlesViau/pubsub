use super::broker_task::support::{a_broker_task, a_payload, admit, publish};
use broker::BrokerTask;
use broker::infrastructure::tokio_broker::{BrokerHandle, TokioCommandInbox};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

pub fn a_full_request_queue() -> (BrokerHandle, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task()
        .without_messages()
        .with_command_capacity(1)
        .build();
    let _reply = admit(&handle, publish(a_payload()));
    (handle, task)
}

pub async fn is_pending<F: Future>(mut future: Pin<&mut F>) -> bool {
    poll_fn(|context| Poll::Ready(future.as_mut().poll(context).is_pending())).await
}

pub async fn within_timeout<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("the broker request timed out")
}
