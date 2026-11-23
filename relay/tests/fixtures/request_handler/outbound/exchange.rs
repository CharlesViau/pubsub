use super::super::{BrokerRequestProcessor, request_processor};
use crate::fixtures::broker::a_broker_with_two_subscribers;
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::support::{admit, complete};
use crate::fixtures::client::a_client_id;
use crate::fixtures::request_handler::subscriptions::{
    a_subscribe_request, an_unsubscribe_request, handle_subscription,
};
use crate::fixtures::request_handler::{decode_frame, handle_publication};
use broker::commands::TakeNextMessageForClient;
use broker::{ClientId, ClientRole, Message, RunningBroker};
use protocol::Packet;
use std::sync::Arc;

pub fn a_delivery_exchange() -> DeliveryExchangeBuilder {
    DeliveryExchangeBuilder {
        client_id: a_client_id(),
    }
}

pub struct DeliveryExchangeBuilder {
    client_id: ClientId,
}

impl DeliveryExchangeBuilder {
    pub fn with_client_id(mut self, client_id: ClientId) -> Self {
        self.client_id = client_id;
        self
    }

    pub async fn build(self) -> DeliveryExchange {
        let running = a_broker_task()
            .with_broker(
                a_broker_with_two_subscribers()
                    .with_client_role(self.client_id, ClientRole::Service)
                    .without_subscriptions()
                    .without_messages(),
            )
            .build_running();
        let exchange = DeliveryExchange {
            requests: request_processor(running.handle().clone(), self.client_id),
            running,
        };
        exchange
            .change_subscription(&a_subscribe_request().build())
            .await;
        exchange
    }
}

pub struct DeliveryExchange {
    requests: BrokerRequestProcessor,
    running: RunningBroker,
}

impl DeliveryExchange {
    pub async fn publish(&self, input: &[u8]) {
        handle_publication(&self.requests, input, &mut Vec::new())
            .await
            .expect("the publication succeeds")
            .expect("the publication frame is complete");
    }

    pub async fn unsubscribe(&self) {
        self.change_subscription(&an_unsubscribe_request().build())
            .await;
    }

    pub async fn take_next_message(&self, client_id: ClientId) -> Option<Arc<Message>> {
        complete(admit(
            self.running.handle(),
            TakeNextMessageForClient { client_id },
        ))
        .await
        .expect("the fixture client is connected")
    }

    pub async fn stop(self) {
        complete(self.running.shutdown()).await;
    }

    async fn change_subscription(&self, input: &[u8]) {
        let mut output = Vec::new();
        handle_subscription(&self.requests, input, &mut output)
            .await
            .expect("the subscription change succeeds")
            .expect("the subscription frame is complete");
        assert!(matches!(
            decode_frame(&output).frame.packet,
            Packet::SubscribeAccepted | Packet::UnsubscribeAccepted
        ));
    }
}
