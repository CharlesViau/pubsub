use super::super::{BrokerRequestProcessor, request_processor};
use crate::fixtures::broker::{BrokerBuilder, a_broker_with_two_subscribers};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::support::{admit, complete};
use crate::fixtures::client::{a_client_id, another_client_id};
use crate::fixtures::message_builder::a_message;
use crate::fixtures::request_handler::{a_publish_request, handle_publication};
use crate::fixtures::topic::{capacity_for_one_message, capacity_for_two_messages};
use crate::request_handler::HandleRequestError;
use broker::commands::{Connect, Publish};
use broker::{
    Broker, BrokerCommand, BrokerHandle, BrokerTask, ClientId, ClientRole, RunningBroker,
    TokioCommandInbox,
};
use broker_fixtures::client_connection::an_open_connection;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::time::timeout;

pub fn a_subscription_exchange() -> SubscriptionExchangeBuilder {
    SubscriptionExchangeBuilder {
        broker: a_subscription_broker(),
        client_id: a_client_id(),
    }
}

pub struct SubscriptionExchangeBuilder {
    broker: BrokerBuilder,
    client_id: ClientId,
}

impl SubscriptionExchangeBuilder {
    pub fn with_role(mut self, role: ClientRole) -> Self {
        self.broker = self.broker.with_client_role(self.client_id, role);
        self
    }

    pub fn without_clients(mut self) -> Self {
        self.broker = self.broker.without_clients();
        self
    }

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
            handler: request_processor(running.handle().clone(), self.client_id),
            running,
        }
    }
}

pub struct SubscriptionExchange {
    handler: BrokerRequestProcessor,
    running: RunningBroker,
}

impl SubscriptionExchange {
    pub async fn handle(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<Option<usize>, HandleRequestError> {
        handle_subscription(&self.handler, input, output).await
    }

    pub async fn publish(&self) {
        let handler = request_processor(self.running.handle().clone(), a_client_id());
        let input = a_publish_request().build();
        let mut output = Vec::new();
        handle_publication(&handler, &input, &mut output)
            .await
            .expect("the fixture publication succeeds")
            .expect("the fixture publication frame is complete");
    }

    pub async fn stop(self) -> Broker {
        complete(self.running.shutdown()).await
    }
}

pub async fn handle_subscription(
    handler: &BrokerRequestProcessor,
    input: &[u8],
    output: &mut Vec<u8>,
) -> Result<Option<usize>, HandleRequestError> {
    timeout(Duration::from_secs(5), handler.handle_next(input, output))
        .await
        .expect("the subscription exchange timed out")
        .map(|handled| handled.map(|request| request.consumed))
}

pub fn a_paused_subscription_exchange() -> (BrokerRequestProcessor, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task().with_broker(a_subscription_broker()).build();
    (subscription_handler(handle), task)
}

pub fn a_subscription_exchange_with_a_full_command_queue()
-> (BrokerRequestProcessor, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task()
        .with_broker(a_subscription_broker())
        .with_command_capacity(capacity_for_one_message())
        .build();
    let _response = admit(
        &handle,
        Connect {
            client_id: a_client_id(),
            role: ClientRole::Service,
            max_pending_messages: capacity_for_two_messages(),
            connection: an_open_connection(),
        },
    );
    (subscription_handler(handle), task)
}

pub fn a_closed_subscription_handler() -> BrokerRequestProcessor {
    let (handler, task) = a_paused_subscription_exchange();
    drop(task);
    handler
}

pub async fn lose_subscription_reply(
    input: &[u8],
) -> (Result<Option<usize>, HandleRequestError>, Vec<u8>) {
    let (handler, task) = a_paused_subscription_exchange();
    let mut output = super::super::a_response_buffer();
    let result = {
        let mut request = pin!(handle_subscription(&handler, input, &mut output));
        let pending =
            poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
        assert!(pending, "the paused broker has not replied");
        drop(task);
        request.await
    };
    (result, output)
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
            .map(|message| message.payload().to_vec())
    })
}

fn subscription_handler(handle: BrokerHandle) -> BrokerRequestProcessor {
    request_processor(handle, a_client_id())
}

fn a_subscription_broker() -> BrokerBuilder {
    a_broker_with_two_subscribers()
        .without_messages()
        .with_client_role(a_client_id(), ClientRole::Service)
        .with_client_role(another_client_id(), ClientRole::Service)
}
