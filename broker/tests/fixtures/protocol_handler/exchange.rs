use crate::fixtures::broker::a_broker;
use crate::fixtures::broker_task::support::{admit, complete, publish};
use crate::fixtures::broker_task::{BrokerTaskBuilder, a_broker_task};
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::another_payload;
use crate::fixtures::topic::{a_topic_id, capacity_for_one_message};
use broker::Broker;
use broker::application::broker_task::BrokerTask;
use broker::infrastructure::protocol_handler::{
    HandlePublishError, HandledPublication, PublishHandler,
};
use broker::infrastructure::tokio_broker::{BrokerHandle, RunningBroker, TokioCommandInbox};
use protocol::FrameCodec;
use std::time::Duration;
use tokio::time::timeout;

pub fn a_protocol_exchange() -> ProtocolExchangeBuilder {
    ProtocolExchangeBuilder {
        broker: a_broker_task().without_messages(),
    }
}

pub struct ProtocolExchangeBuilder {
    broker: BrokerTaskBuilder,
}

impl ProtocolExchangeBuilder {
    pub fn with_pending_publication(mut self) -> Self {
        self.broker = self
            .broker
            .with_broker(a_broker().without_dispatched_messages());
        self
    }

    pub fn with_full_topic(mut self) -> Self {
        self.broker = self
            .broker
            .with_broker(a_broker().with_topic_capacity(a_topic_id(), capacity_for_one_message()));
        self
    }

    pub fn with_full_mailbox(mut self) -> Self {
        self.broker = self.broker.with_broker(
            a_broker()
                .without_pending_messages()
                .with_client_capacity(a_client_id(), capacity_for_one_message()),
        );
        self
    }

    pub fn build(self) -> ProtocolExchange {
        let running = self.broker.build_running();
        ProtocolExchange {
            handler: PublishHandler::new(running.handle().clone(), FrameCodec::default()),
            running,
        }
    }
}

pub struct ProtocolExchange {
    handler: PublishHandler<BrokerHandle>,
    running: RunningBroker,
}

impl ProtocolExchange {
    pub async fn handle(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<Option<HandledPublication>, HandlePublishError> {
        handle_request(&self.handler, input, output).await
    }

    pub async fn stop(self) -> Broker {
        complete(self.running.shutdown()).await
    }
}

pub async fn handle_request(
    handler: &PublishHandler<BrokerHandle>,
    input: &[u8],
    output: &mut Vec<u8>,
) -> Result<Option<HandledPublication>, HandlePublishError> {
    timeout(Duration::from_secs(5), handler.handle_next(input, output))
        .await
        .expect("the protocol exchange timed out")
}

pub fn a_paused_exchange() -> (PublishHandler<BrokerHandle>, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task().without_messages().build();
    (PublishHandler::new(handle, FrameCodec::default()), task)
}

pub fn a_full_command_exchange() -> (PublishHandler<BrokerHandle>, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task()
        .without_messages()
        .with_command_capacity(capacity_for_one_message())
        .build();
    let _response = admit(&handle, publish(another_payload()));
    (PublishHandler::new(handle, FrameCodec::default()), task)
}

pub fn a_closed_handler() -> PublishHandler<BrokerHandle> {
    let (handler, task) = a_paused_exchange();
    drop(task);
    handler
}
