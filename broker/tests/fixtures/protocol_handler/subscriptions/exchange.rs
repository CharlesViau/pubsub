use crate::fixtures::broker::{BrokerBuilder, a_broker_with_two_subscribers};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::support::{admit, complete};
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::protocol_handler::{a_publish_request, handle_request};
use crate::fixtures::topic::{capacity_for_one_message, capacity_for_two_messages};
use broker::Broker;
use broker::application::broker_task::{BrokerCommand, BrokerTask, Connect, Publish};
use broker::domain::client::ClientId;
use broker::infrastructure::protocol_handler::{
    HandleSubscriptionError, PublishHandler, SubscriptionHandler,
};
use broker::infrastructure::tokio_broker::{BrokerHandle, RunningBroker, TokioCommandInbox};
use protocol::FrameCodec;
use std::time::Duration;
use tokio::time::timeout;

pub fn a_subscription_exchange() -> SubscriptionExchangeBuilder {
    SubscriptionExchangeBuilder {
        broker: a_broker_with_two_subscribers().without_messages(),
        client_id: a_client_id(),
    }
}

pub struct SubscriptionExchangeBuilder {
    broker: BrokerBuilder,
    client_id: ClientId,
}

impl SubscriptionExchangeBuilder {
    pub fn without_subscriptions(mut self) -> Self {
        self.broker = self.broker.without_subscriptions();
        self
    }

    pub fn with_client_id(mut self, client_id: ClientId) -> Self {
        self.client_id = client_id;
        self
    }

    pub fn build(self) -> SubscriptionExchange {
        let running = a_broker_task().with_broker(self.broker).build_running();
        SubscriptionExchange {
            handler: SubscriptionHandler::new(
                running.handle().clone(),
                self.client_id,
                FrameCodec::default(),
            ),
            running,
        }
    }
}

pub struct SubscriptionExchange {
    handler: SubscriptionHandler<BrokerHandle>,
    running: RunningBroker,
}

impl SubscriptionExchange {
    pub async fn handle(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<Option<usize>, HandleSubscriptionError> {
        handle_subscription(&self.handler, input, output).await
    }

    pub async fn publish(&self) {
        let handler = PublishHandler::new(self.running.handle().clone(), FrameCodec::default());
        let input = a_publish_request().build();
        let mut output = Vec::new();
        handle_request(&handler, &input, &mut output)
            .await
            .expect("the fixture publication succeeds")
            .expect("the fixture publication frame is complete");
    }

    pub async fn stop(self) -> Broker {
        complete(self.running.shutdown()).await
    }
}

pub async fn handle_subscription(
    handler: &SubscriptionHandler<BrokerHandle>,
    input: &[u8],
    output: &mut Vec<u8>,
) -> Result<Option<usize>, HandleSubscriptionError> {
    timeout(Duration::from_secs(5), handler.handle_next(input, output))
        .await
        .expect("the subscription exchange timed out")
}

pub fn a_paused_subscription_exchange() -> (
    SubscriptionHandler<BrokerHandle>,
    BrokerTask<TokioCommandInbox>,
) {
    let (handle, task) = a_broker_task()
        .with_broker(a_broker_with_two_subscribers().without_messages())
        .build();
    (subscription_handler(handle), task)
}

pub fn a_full_subscription_exchange() -> (
    SubscriptionHandler<BrokerHandle>,
    BrokerTask<TokioCommandInbox>,
) {
    let (handle, task) = a_broker_task()
        .with_broker(a_broker_with_two_subscribers().without_messages())
        .with_command_capacity(capacity_for_one_message())
        .build();
    let _response = admit(
        &handle,
        Connect {
            client_id: a_client_id(),
            max_pending_messages: capacity_for_two_messages(),
        },
    );
    (subscription_handler(handle), task)
}

pub fn a_closed_subscription_handler() -> SubscriptionHandler<BrokerHandle> {
    let (handler, task) = a_paused_subscription_exchange();
    drop(task);
    handler
}

pub fn publish_and_take_deliveries(broker: &mut Broker) -> [Option<Vec<u8>>; 2] {
    Publish {
        message: a_message().build(),
    }
    .execute(broker)
    .expect("the fixture topic has capacity");
    take_deliveries(broker)
}

pub fn take_deliveries(broker: &mut Broker) -> [Option<Vec<u8>>; 2] {
    [a_client_id(), another_client_id()].map(|client_id| {
        broker
            .take_next_message_for_client(client_id)
            .expect("the fixture clients are connected")
            .map(|message| message.payload.clone())
    })
}

fn subscription_handler(handle: BrokerHandle) -> SubscriptionHandler<BrokerHandle> {
    SubscriptionHandler::new(handle, a_client_id(), FrameCodec::default())
}
