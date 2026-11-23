use super::{BrokerRequestProcessor, request_processor};
use crate::fixtures::broker::a_service_broker;
use crate::fixtures::broker_task::support::{admit, complete, publish};
use crate::fixtures::broker_task::{BrokerTaskBuilder, a_broker_task};
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::another_payload;
use crate::fixtures::topic::{a_topic_id, capacity_for_one_message};
use crate::request_handler::HandleRequestError;
use broker::{Broker, BrokerTask, DispatchReport, RunningBroker, TokioCommandInbox};
use communication::ProcessedRequest;
use std::time::Duration;
use tokio::time::timeout;

pub fn a_publication_exchange() -> PublicationExchangeBuilder {
    PublicationExchangeBuilder {
        broker: a_broker_task().with_broker(a_service_broker().without_messages()),
    }
}

pub struct PublicationExchangeBuilder {
    broker: BrokerTaskBuilder,
}

impl PublicationExchangeBuilder {
    pub fn with_pending_publication(mut self) -> Self {
        self.broker = self
            .broker
            .with_broker(a_service_broker().without_dispatched_messages());
        self
    }

    pub fn with_full_topic(mut self) -> Self {
        self.broker = self.broker.with_broker(
            a_service_broker().with_topic_capacity(a_topic_id(), capacity_for_one_message()),
        );
        self
    }

    pub fn with_full_mailbox(mut self) -> Self {
        self.broker = self.broker.with_broker(
            a_service_broker()
                .without_pending_messages()
                .with_client_capacity(a_client_id(), capacity_for_one_message()),
        );
        self
    }

    pub fn build(self) -> PublicationExchange {
        let running = self.broker.build_running();
        PublicationExchange {
            handler: request_processor(running.handle().clone(), a_client_id()),
            running,
        }
    }
}

pub struct PublicationExchange {
    handler: BrokerRequestProcessor,
    running: RunningBroker,
}

impl PublicationExchange {
    pub async fn handle(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<Option<ProcessedRequest<Vec<DispatchReport>>>, HandleRequestError> {
        handle_publication(&self.handler, input, output).await
    }

    pub async fn stop(self) -> Broker {
        complete(self.running.shutdown()).await
    }
}

pub async fn handle_publication(
    handler: &BrokerRequestProcessor,
    input: &[u8],
    output: &mut Vec<u8>,
) -> Result<Option<ProcessedRequest<Vec<DispatchReport>>>, HandleRequestError> {
    timeout(Duration::from_secs(5), handler.handle_next(input, output))
        .await
        .expect("the protocol exchange timed out")
}

pub fn a_paused_publication_exchange() -> (BrokerRequestProcessor, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task()
        .with_broker(a_service_broker().without_messages())
        .build();
    (request_processor(handle, a_client_id()), task)
}

pub fn a_publication_exchange_with_a_full_command_queue()
-> (BrokerRequestProcessor, BrokerTask<TokioCommandInbox>) {
    let (handle, task) = a_broker_task()
        .with_broker(a_service_broker().without_messages())
        .with_command_capacity(capacity_for_one_message())
        .build();
    let _response = admit(&handle, publish(another_payload()));
    (request_processor(handle, a_client_id()), task)
}

pub fn a_closed_publication_handler() -> BrokerRequestProcessor {
    let (handler, task) = a_paused_publication_exchange();
    drop(task);
    handler
}
