use super::config::QuicServerConfig;
use super::encoding::EncodedDeliveries;
use super::notifications::DeliveryNotifications;
use super::publisher::NotifyingPublisher;
use super::{SessionError, delivery, requests};
use crate::application::broker_task::{BrokerCommand, Connect, Disconnect};
use crate::domain::client::ClientId;
use crate::infrastructure::protocol_handler::RequestHandler;
use crate::infrastructure::tokio_broker::BrokerHandle;
use protocol::FrameCodec;
use std::future::Future;
use std::sync::Arc;
use transport::quic;

const SESSION_ENDED: quic::VarInt = quic::VarInt::from_u32(1);

#[derive(Clone)]
pub(super) struct SessionContext {
    handle: BrokerHandle,
    notifications: DeliveryNotifications,
    encoded: Arc<EncodedDeliveries>,
    codec: FrameCodec,
    mailbox_capacity: usize,
}

impl SessionContext {
    pub(super) fn new(handle: BrokerHandle, config: &QuicServerConfig) -> Self {
        Self {
            handle,
            notifications: DeliveryNotifications::default(),
            encoded: Arc::new(EncodedDeliveries::new(
                config.codec,
                config.encoded_delivery_capacity,
            )),
            codec: config.codec,
            mailbox_capacity: config.client_mailbox_capacity.get(),
        }
    }

    pub(super) async fn run(
        self,
        incoming: quic::Incoming,
        client_id: ClientId,
    ) -> Result<(), SessionError> {
        let connection = incoming.await?;
        let ready = self.notifications.register(client_id);
        let result = self.serve(&connection, client_id, ready).await;
        self.notifications.remove(client_id);
        self.execute(Disconnect { client_id }).await?;
        result
    }

    async fn serve(
        &self,
        connection: &quic::Connection,
        client_id: ClientId,
        ready: Arc<tokio::sync::Notify>,
    ) -> Result<(), SessionError> {
        self.connect_client(client_id).await?;
        let receiving = self.receive_requests(connection, client_id);
        let sending = delivery::deliver_messages(
            connection,
            &self.handle,
            client_id,
            ready,
            self.encoded.clone(),
        );
        let (requests_result, deliveries_result) = tokio::join!(
            close_when_done(connection, receiving),
            close_when_done(connection, sending),
        );
        requests_result.and(deliveries_result)
    }

    async fn connect_client(&self, client_id: ClientId) -> Result<(), SessionError> {
        self.execute(Connect {
            client_id,
            max_pending_messages: self.mailbox_capacity,
        })
        .await
    }

    async fn receive_requests(
        &self,
        connection: &quic::Connection,
        client_id: ClientId,
    ) -> Result<(), SessionError> {
        let publisher = NotifyingPublisher::new(self.handle.clone(), self.notifications.clone());
        let handler = RequestHandler::new(publisher, self.handle.clone(), client_id, self.codec);
        requests::handle_requests(connection, handler, self.codec).await
    }

    async fn execute<C: BrokerCommand>(&self, command: C) -> Result<C::Output, SessionError> {
        self.handle
            .send(command)
            .await
            .map_err(|_| SessionError::BrokerClosed)?
            .await
            .map_err(|_| SessionError::ReplyLost)
    }
}

async fn close_when_done(
    connection: &quic::Connection,
    operation: impl Future<Output = Result<(), SessionError>>,
) -> Result<(), SessionError> {
    let result = operation.await;
    let reason = result
        .as_ref()
        .err()
        .map_or_else(|| "request stream ended".into(), ToString::to_string);
    connection.close(SESSION_ENDED, reason.as_bytes());
    result
}
