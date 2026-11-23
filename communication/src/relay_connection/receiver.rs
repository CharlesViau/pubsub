use super::session::Session;
use crate::Delivery;
use crate::ReceiveError;
use crate::quic::DeliveryReceiver;
use std::sync::Arc;

pub struct RelayReceiver {
    session: Arc<Session>,
    receiver: DeliveryReceiver,
}

impl RelayReceiver {
    pub(super) fn new(session: Arc<Session>) -> Self {
        let receiver = session.connection.delivery_receiver();
        Self { session, receiver }
    }

    pub async fn receive(&mut self) -> Result<Delivery<'_>, ReceiveError> {
        self.session.connection.ensure_open()?;
        let result = self.receiver.receive().await.map_err(ReceiveError::from);
        if result.is_err() {
            self.session.connection.abort_incomplete_exchange();
        }
        result
    }
}
