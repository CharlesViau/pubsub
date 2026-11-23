use super::RequestTimeouts;
use super::authentication::{ConnectionAdmission, PlayerAdmission, authenticate_connection};
use super::client_connection::QuicClientConnection;
use super::config::QuicServerConfig;
use super::delivery_encoding_cache::DeliveryEncodingCache;
use super::{ClientError, requests};
use crate::metrics::{RelayMetrics, count};
use crate::request_handler::{BrokerRequestHandler, PublishRateLimit, SessionRefresher};
use authentication::{AuthenticatedIdentity, AuthenticationGateway};
use broker::commands::{ConnectClient, Disconnect};
use broker::{BrokerHandle, Client, ClientId, ClientRole};
use communication::quic::{self, CloseReason, IncomingRequests};
use communication::{MessageLimits, RequestProcessor};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, watch};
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
    service_mailbox_capacity: usize,
    player_publish_rate: Option<PublishRateLimit>,
    reliable_lanes: NonZeroUsize,
    pub(super) max_pending_connections: Option<NonZeroUsize>,
    delivery_batch_size: NonZeroUsize,
    request_timeouts: RequestTimeouts,
    authentication: Option<Arc<dyn AuthenticationGateway>>,
    pub(super) metrics: Arc<RelayMetrics>,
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
            service_mailbox_capacity: config.service_mailbox_capacity(),
            player_publish_rate: config.limits.player_publish_rate,
            reliable_lanes: config.limits.reliable_lanes,
            max_pending_connections: config.limits.max_pending_connections,
            delivery_batch_size: config.delivery_batch_size,
            request_timeouts: config.request_timeouts,
            authentication: config.authentication.clone(),
            metrics: Arc::default(),
        }
    }

    pub(super) fn with_metrics(mut self, metrics: Arc<RelayMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Serves one connection from handshake to disconnection. `pending` is
    /// the admission slot the connection occupies until it has proven who it
    /// is; it is released as soon as admission succeeds or fails.
    pub(super) async fn serve_connection(
        self,
        incoming: quic::Incoming,
        client_id: ClientId,
        pending: Option<OwnedSemaphorePermit>,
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
                count(&self.metrics.authentications_rejected);
                tracing::debug!(client_id = client_id.0, %error, "connection was not admitted");
                let result = Err(error);
                close_after_result(&connection, &result);
                return result;
            }
        };
        drop(pending);
        let role = match &admission {
            ConnectionAdmission::VerifiedService => "service",
            ConnectionAdmission::AuthenticatedPlayer(_) => "player",
        };
        count(&self.metrics.connections_accepted);
        tracing::debug!(client_id = client_id.0, role, "client connected");
        let connection =
            Arc::new(QuicClientConnection::new(connection).with_metrics(self.metrics.clone()));
        let client_result = close_when_done(
            connection.connection(),
            self.serve(&connection, client_id, admission),
        )
        .await;
        count(&self.metrics.connections_closed);
        match &client_result {
            Ok(()) => tracing::debug!(client_id = client_id.0, role, "client disconnected"),
            Err(error) => {
                if matches!(error, ClientError::AuthenticationExpired) {
                    count(&self.metrics.sessions_expired);
                }
                tracing::debug!(client_id = client_id.0, role, %error, "client disconnected");
            }
        }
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
        let (requests, session) = self
            .complete_admission(connection, client_id, admission)
            .await?;
        self.serve_until_expiration(connection, client_id, requests, session)
            .await
    }

    async fn complete_admission(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        admission: ConnectionAdmission,
    ) -> Result<(Option<IncomingRequests>, Option<PlayerSession>), ClientError> {
        match admission {
            ConnectionAdmission::VerifiedService => {
                self.register_client(Client::new_with_connection(
                    client_id,
                    ClientRole::Service,
                    self.service_mailbox_capacity,
                    connection.clone(),
                ))
                .await?;
                Ok((None, None))
            }
            ConnectionAdmission::AuthenticatedPlayer(mut player) => {
                let expires = player.expiration_deadline()?;
                self.complete_player_admission(connection, client_id, &mut player, expires)
                    .await?;
                let session = PlayerSession {
                    identity: player.identity,
                    expires,
                };
                Ok((Some(player.requests), Some(session)))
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

    /// Sends the client its pending messages until the connection ends,
    /// either as part of the caller's task or on a task of its own.
    fn deliver(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        on_own_task: bool,
    ) -> impl Future<Output = Result<(), ClientError>> + use<> {
        let connection = connection.clone();
        let broker_handle = self.broker_handle.clone();
        let delivery_cache = self.delivery_cache.clone();
        let (batch_size, lanes) = (self.delivery_batch_size, self.reliable_lanes);
        let delivering = async move {
            connection
                .deliver_messages(&broker_handle, client_id, delivery_cache, batch_size, lanes)
                .await
        };
        async move {
            if !on_own_task {
                return delivering.await;
            }
            let mut task = AbortOnDrop(tokio::spawn(delivering));
            match (&mut task.0).await {
                Ok(result) => result,
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(_) => Err(ClientError::DeliveryTaskStopped),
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
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        requests: Option<IncomingRequests>,
        session: Option<PlayerSession>,
    ) -> Result<(), ClientError> {
        // A service carries every player's traffic in both directions. Its
        // deliveries get a task of their own so that sending to the game
        // server and receiving from it can use two cores. A player's light
        // traffic stays on a single task.
        let deliveries_on_own_task = session.is_none();
        let (handler, expiry) = self.request_processor(client_id, session);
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
        let sending = self.deliver(connection, client_id, deliveries_on_own_task);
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
            _ = wait_for_expiration(expiry) => {
                connection.connection().close_with_reason(CloseReason::AuthenticationExpired);
                Err(ClientError::AuthenticationExpired)
            }
            result = &mut serving => result,
        }
    }

    /// Builds the request handler for one connection, together with the
    /// receiver that reports when a player session expires.
    fn request_processor(
        &self,
        client_id: ClientId,
        session: Option<PlayerSession>,
    ) -> (
        RequestProcessor<BrokerRequestHandler<BrokerHandle, BrokerHandle>>,
        Option<watch::Receiver<Instant>>,
    ) {
        let mut handler = BrokerRequestHandler::new(
            self.broker_handle.clone(),
            self.broker_handle.clone(),
            self.broker_handle.clone(),
            client_id,
        )
        .with_control(self.broker_handle.clone())
        .with_metrics(self.metrics.clone());
        let mut expiry = None;
        if let Some(session) = session {
            if let Some(limit) = self.player_publish_rate {
                handler = handler.with_publish_rate(limit);
            }
            expiry = Some(match &self.authentication {
                Some(gateway) => {
                    let (refresher, expiry) =
                        SessionRefresher::new(gateway.clone(), session.identity, session.expires);
                    handler = handler.with_session(refresher);
                    expiry
                }
                None => watch::channel(session.expires).1,
            });
        }
        (RequestProcessor::new(handler, self.message_limits), expiry)
    }
}

/// Stops a spawned task when the future that owns it is dropped, so a
/// connection never leaves work running after it has ended.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What the relay remembers about an admitted player for token refreshes.
struct PlayerSession {
    identity: AuthenticatedIdentity,
    expires: Instant,
}

/// Completes when the session's latest deadline passes. A refresh moves the
/// deadline; if the refresher is gone the last deadline stands.
async fn wait_for_expiration(expiry: Option<watch::Receiver<Instant>>) {
    let Some(mut expiry) = expiry else {
        return std::future::pending().await;
    };
    loop {
        let deadline = *expiry.borrow_and_update();
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return,
            changed = expiry.changed() => {
                if changed.is_err() {
                    return tokio::time::sleep_until(deadline).await;
                }
            }
        }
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
