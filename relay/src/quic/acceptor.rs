use super::RequestTimeouts;
use super::authentication::{ConnectionAdmission, PlayerAdmission, authenticate_connection};
use super::client_connection::QuicClientConnection;
use super::config::QuicServerConfig;
use super::delivery_encoding_cache::DeliveryEncodingCache;
use super::{ClientError, requests};
use crate::request_handler::BrokerRequestHandler;
use authentication::AuthenticationGateway;
use broker::commands::{ConnectClient, Disconnect};
use broker::{BrokerHandle, Client, ClientId, ClientRole};
use communication::quic::{self, CloseReason, IncomingRequests};
use communication::{MessageLimits, RequestProcessor};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::time::Instant;

#[cfg(test)]
#[path = "../../tests/quic_support/registration.rs"]
mod tests;

const CLIENT_ENDED: quic::VarInt = quic::VarInt::from_u32(1);

#[derive(Clone)]
pub(super) struct ClientAcceptor {
    broker_handle: BrokerHandle,
    delivery_cache: Arc<DeliveryEncodingCache>,
    message_limits: MessageLimits,
    client_mailbox_capacity: usize,
    delivery_batch_size: NonZeroUsize,
    request_timeouts: RequestTimeouts,
    authentication: Option<Arc<dyn AuthenticationGateway>>,
}

impl ClientAcceptor {
    pub(super) fn new(broker_handle: BrokerHandle, config: &QuicServerConfig) -> Self {
        Self {
            broker_handle,
            delivery_cache: Arc::new(DeliveryEncodingCache::new(
                config.message_limits,
                config.encoded_delivery_capacity,
            )),
            message_limits: config.message_limits,
            client_mailbox_capacity: config.client_mailbox_capacity.get(),
            delivery_batch_size: config.delivery_batch_size,
            request_timeouts: config.request_timeouts,
            authentication: config.authentication.clone(),
        }
    }

    pub(super) async fn serve_connection(
        self,
        incoming: quic::Incoming,
        client_id: ClientId,
    ) -> Result<(), ClientError> {
        let connection = quic::QuicConnection::new(incoming.await?, self.message_limits);
        let admission = match authenticate_connection(
            &connection,
            self.authentication.as_deref(),
            self.request_timeouts,
        )
        .await
        {
            Ok(admission) => admission,
            Err(error) => {
                let result = Err(error);
                close_after_result(&connection, &result);
                return result;
            }
        };
        let connection = Arc::new(QuicClientConnection::new(connection));
        let client_result = close_when_done(
            connection.connection(),
            self.serve(&connection, client_id, admission),
        )
        .await;
        if !matches!(&client_result, Err(ClientError::ClientAlreadyConnected)) {
            self.broker_handle.request(Disconnect { client_id }).await?;
        }
        client_result
    }

    async fn serve(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        admission: ConnectionAdmission,
    ) -> Result<(), ClientError> {
        let (requests, expires) = self
            .complete_admission(connection, client_id, admission)
            .await?;
        self.serve_until_expiration(connection, client_id, requests, expires)
            .await
    }

    async fn complete_admission(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        admission: ConnectionAdmission,
    ) -> Result<(Option<IncomingRequests>, Option<Instant>), ClientError> {
        match admission {
            ConnectionAdmission::VerifiedService => {
                self.register_client(Client::new_with_connection(
                    client_id,
                    ClientRole::Service,
                    self.client_mailbox_capacity,
                    connection.clone(),
                ))
                .await?;
                Ok((None, None))
            }
            ConnectionAdmission::AuthenticatedPlayer(mut player) => {
                let expires = player.expiration_deadline()?;
                self.complete_player_admission(connection, client_id, &mut player, expires)
                    .await?;
                Ok((Some(player.requests), Some(expires)))
            }
        }
    }

    async fn complete_player_admission(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        player: &mut PlayerAdmission,
        expires: Instant,
    ) -> Result<(), ClientError> {
        let deadline = expires.min(player.deadline);
        let register = async {
            self.register_client(Client::new_authenticated_with_connection(
                client_id,
                player.identity.clone(),
                self.client_mailbox_capacity,
                connection.clone(),
            ))
            .await?;
            player.confirm(client_id).await
        };
        tokio::pin!(register);
        tokio::select! {
            biased;
            result = &mut register => result,
            _ = tokio::time::sleep_until(deadline) => {
                let result = Err(if expires <= Instant::now() {
                    ClientError::AuthenticationExpired
                } else {
                    ClientError::FirstRequestTimedOut
                });
                close_after_result(connection.connection(), &result);
                result
            }
        }
    }

    async fn register_client(&self, client: Client) -> Result<(), ClientError> {
        if self.broker_handle.request(ConnectClient { client }).await? {
            Ok(())
        } else {
            Err(ClientError::ClientAlreadyConnected)
        }
    }

    async fn serve_until_expiration(
        &self,
        connection: &QuicClientConnection,
        client_id: ClientId,
        requests: Option<IncomingRequests>,
        expires: Option<Instant>,
    ) -> Result<(), ClientError> {
        let handler = self.request_processor(client_id);
        let receiving = requests::handle_requests(
            connection.connection(),
            &handler,
            self.request_timeouts,
            requests,
        );
        let mut publications = connection.connection().unreliable_publications();
        let publishing = async {
            publications
                .serve(&handler)
                .await
                .map_err(ClientError::from)
        };
        let sending = connection.deliver_messages(
            &self.broker_handle,
            client_id,
            self.delivery_cache.clone(),
            self.delivery_batch_size,
        );
        let serving = async {
            let (received, sent, published) = tokio::join!(
                close_when_done(connection.connection(), receiving),
                close_when_done(connection.connection(), sending),
                close_when_done(connection.connection(), publishing),
            );
            received.and(sent).and(published)
        };
        tokio::pin!(serving);
        tokio::select! {
            biased;
            _ = wait_for_expiration(expires) => {
                connection.connection().close_with_reason(CloseReason::AuthenticationExpired);
                Err(ClientError::AuthenticationExpired)
            }
            result = &mut serving => result,
        }
    }

    fn request_processor(
        &self,
        client_id: ClientId,
    ) -> RequestProcessor<BrokerRequestHandler<BrokerHandle, BrokerHandle>> {
        let handler = BrokerRequestHandler::new(
            self.broker_handle.clone(),
            self.broker_handle.clone(),
            self.broker_handle.clone(),
            client_id,
        );
        RequestProcessor::new(handler, self.message_limits)
    }
}

async fn wait_for_expiration(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn close_when_done(
    connection: &quic::QuicConnection,
    operation: impl Future<Output = Result<(), ClientError>>,
) -> Result<(), ClientError> {
    let result = operation.await;
    close_after_result(connection, &result);
    result
}

fn close_after_result(connection: &quic::QuicConnection, result: &Result<(), ClientError>) {
    let reason = result
        .as_ref()
        .err()
        .map_or_else(|| "request stream ended".into(), ToString::to_string);
    if matches!(result, Err(ClientError::AuthenticationExpired)) {
        connection.close_with_details(CloseReason::AuthenticationExpired, reason.as_bytes());
    } else {
        connection.close(CLIENT_ENDED, reason.as_bytes());
    }
}
