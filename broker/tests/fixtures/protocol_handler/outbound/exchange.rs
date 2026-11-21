use crate::fixtures::broker::a_broker_with_two_subscribers;
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::support::{admit, complete};
use crate::fixtures::client::a_client_id;
use crate::fixtures::protocol_handler::handle_request;
use crate::fixtures::protocol_handler::subscriptions::{
    a_subscribe_request, an_unsubscribe_request, handle_subscription,
};
use broker::application::broker_task::TakeNextMessageForClient;
use broker::domain::client::ClientId;
use broker::domain::message::Message;
use broker::infrastructure::protocol_handler::{PublishHandler, SubscriptionHandler};
use broker::infrastructure::tokio_broker::{BrokerHandle, RunningBroker};
use protocol::FrameCodec;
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
                    .without_subscriptions()
                    .without_messages(),
            )
            .build_running();
        let exchange = DeliveryExchange {
            subscriptions: SubscriptionHandler::new(
                running.handle().clone(),
                self.client_id,
                FrameCodec::default(),
            ),
            publications: PublishHandler::new(running.handle().clone(), FrameCodec::default()),
            running,
        };
        exchange
            .change_subscription(&a_subscribe_request().build())
            .await;
        exchange
    }
}

pub struct DeliveryExchange {
    subscriptions: SubscriptionHandler<BrokerHandle>,
    publications: PublishHandler<BrokerHandle>,
    running: RunningBroker,
}

impl DeliveryExchange {
    pub async fn publish(&self, input: &[u8]) {
        handle_request(&self.publications, input, &mut Vec::new())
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
        handle_subscription(&self.subscriptions, input, &mut Vec::new())
            .await
            .expect("the subscription change succeeds")
            .expect("the subscription frame is complete");
    }
}
