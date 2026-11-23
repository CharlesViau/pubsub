use super::broker_request::within_timeout;
use super::client::a_client_id;
use super::client_connection::{
    RecordingConnection, a_broker_with_pending_delivery, a_client_connection,
};
use broker::Broker;
use broker::CommandInbox;
use broker::commands::NextDeliveryBatch;
use broker::domain::client::{DeliveryBatch, DeliveryBatchError};
use broker::infrastructure::tokio_broker::{BrokerHandle, TokioCommandInbox, channel};
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::oneshot;

pub fn a_delivery_channel() -> DeliveryChannel {
    let connection = a_client_connection();
    let (handle, inbox) = channel(NonZeroUsize::MIN);
    DeliveryChannel {
        broker: a_broker_with_pending_delivery(connection.clone()),
        connection,
        handle,
        inbox,
    }
}

pub struct DeliveryChannel {
    pub connection: Arc<RecordingConnection>,
    broker: Broker,
    handle: BrokerHandle,
    inbox: TokioCommandInbox,
}

impl DeliveryChannel {
    pub fn request_batch(
        &self,
    ) -> oneshot::Receiver<Result<Option<DeliveryBatch>, DeliveryBatchError>> {
        self.handle
            .try_send(NextDeliveryBatch {
                client_id: a_client_id(),
                completed: None,
                max_messages: NonZeroUsize::MIN,
            })
            .unwrap()
    }

    pub async fn execute_next(&mut self) {
        within_timeout(self.inbox.receive())
            .await
            .unwrap()
            .execute(&mut self.broker);
    }

    pub fn next_batch(&mut self) -> Result<Option<DeliveryBatch>, DeliveryBatchError> {
        self.broker
            .next_delivery_batch(a_client_id(), None, NonZeroUsize::MIN)
    }
}
