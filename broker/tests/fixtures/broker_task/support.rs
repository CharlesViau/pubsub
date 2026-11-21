use super::BrokerTaskBuilder;
pub use super::a_broker_task;
pub use super::commands::publish;
pub use crate::fixtures::client::a_client_id;
pub use crate::fixtures::payload::{a_payload, another_payload};
pub use crate::fixtures::topic::a_topic_id;
use broker::Broker;
use broker::application::broker_task::BrokerCommand;
use broker::domain::message::Message;
use broker::infrastructure::tokio_broker::{BrokerHandle, RunningBroker};
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

pub fn start_broker(builder: BrokerTaskBuilder) -> BrokerTestDriver {
    BrokerTestDriver {
        running: builder.build_running(),
    }
}

pub struct BrokerTestDriver {
    running: RunningBroker,
}

impl BrokerTestDriver {
    pub async fn request<C: BrokerCommand + Debug>(&self, command: C) -> C::Output {
        request(self.running.handle(), command).await
    }

    pub fn spawn_request<C: BrokerCommand + Debug>(&self, command: C) -> JoinHandle<C::Output> {
        let handle = self.running.handle().clone();
        tokio::spawn(async move { request(&handle, command).await })
    }

    pub async fn stop(self) -> Broker {
        complete(self.running.shutdown()).await
    }
}

async fn request<C: BrokerCommand + Debug>(handle: &BrokerHandle, command: C) -> C::Output {
    complete(admit(handle, command)).await
}

pub fn admit<C: BrokerCommand + Debug>(
    handle: &BrokerHandle,
    command: C,
) -> oneshot::Receiver<C::Output> {
    handle
        .try_send(command)
        .expect("the command queue has capacity")
}

pub async fn complete<T, E: Debug>(operation: impl Future<Output = Result<T, E>>) -> T {
    timeout(Duration::from_secs(5), operation)
        .await
        .expect("the operation timed out")
        .expect("the operation failed")
}

pub fn next_delivery(broker: &mut Broker) -> Arc<Message> {
    broker
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .expect("the subscriber receives the publication")
}
