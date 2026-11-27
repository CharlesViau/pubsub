use super::RequestTimeouts;
use super::authentication::{ConnectionAdmission, PlayerAdmission, authenticate_connection};
use super::client_connection::QuicClientConnection;
use super::config::QuicServerConfig;
use super::{ClientError, requests};
use crate::metrics::RelayMetrics;
use crate::request_handler::{
    BrokerPorts, BrokerRequestHandler, DeliveryEncoder, PublishRateLimit, SessionRefresher,
};
use authentication::{AuthenticatedIdentity, AuthenticationGateway};
use broker::commands::{ConnectClient, Disconnect};
use broker::{BrokerHandle, Client, ClientId, ClientRole, DeliveryBatchError, DeliveryQueue};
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

#[cfg(test)]
#[path = "../../tests/quic_support/session_expiration.rs"]
mod session_expiration_tests;

#[derive(Clone)]
pub(super) struct ClientAcceptor {
    broker_handle: BrokerHandle,
    /// Shared by every connection: the one that admits a publication
    /// encodes its delivery, and the ones that receive it send those bytes.
    delivery_encoder: Arc<DeliveryEncoder>,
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
            delivery_encoder: Arc::new(DeliveryEncoder::new(config.message_limits)),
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
                self.metrics.authentication_rejected();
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
        self.metrics.connection_accepted();
        tracing::debug!(client_id = client_id.0, role, "client connected");
        let connection =
            Arc::new(QuicClientConnection::new(connection).with_metrics(self.metrics.clone()));
        let client_result = close_when_done(
            connection.connection(),
            self.serve(&connection, client_id, admission),
        )
        .await;
        self.metrics.connection_closed();
        match &client_result {
            Ok(()) => tracing::debug!(client_id = client_id.0, role, "client disconnected"),
            Err(error) => {
                if matches!(error, ClientError::AuthenticationExpired) {
                    self.metrics.session_expired();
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
        let admitted = self
            .complete_admission(connection, client_id, admission)
            .await?;
        self.serve_until_expiration(connection, client_id, admitted)
            .await
    }

    async fn complete_admission(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        admission: ConnectionAdmission,
    ) -> Result<AdmittedClient, ClientError> {
        match admission {
            ConnectionAdmission::VerifiedService => {
                let deliveries = self
                    .register_client(Client::new_with_connection(
                        client_id,
                        ClientRole::Service,
                        self.service_mailbox_capacity,
                        connection.clone(),
                    ))
                    .await?;
                Ok(AdmittedClient {
                    requests: None,
                    session: None,
                    deliveries,
                })
            }
            ConnectionAdmission::AuthenticatedPlayer(mut player) => {
                let expires = player.expiration_deadline()?;
                let deliveries = self
                    .complete_player_admission(connection, client_id, &mut player, expires)
                    .await?;
                let session = PlayerSession {
                    identity: player.identity,
                    expires,
                };
                Ok(AdmittedClient {
                    requests: Some(player.requests),
                    session: Some(session),
                    deliveries,
                })
            }
        }
    }

    async fn complete_player_admission(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        player: &mut PlayerAdmission,
        expires: Instant,
    ) -> Result<DeliveryQueue, ClientError> {
        let deadline = expires.min(player.deadline);
        let register = async {
            let deliveries = self
                .register_client(Client::new_authenticated_with_connection(
                    client_id,
                    player.identity.clone(),
                    self.client_mailbox_capacity,
                    connection.clone(),
                ))
                .await?;
            player.confirm(client_id).await?;
            Ok(deliveries)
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
        deliveries: DeliveryQueue,
        on_own_task: bool,
    ) -> impl Future<Output = Result<(), ClientError>> + use<> {
        let connection = connection.clone();
        let encoder = self.delivery_encoder.clone();
        let (batch_size, lanes) = (self.delivery_batch_size, self.reliable_lanes);
        let delivering = async move {
            connection
                .deliver_messages(deliveries, encoder, batch_size, lanes)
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

    /// Registers the client with the broker and returns the queue from which
    /// its connection collects messages. The queue is taken first: once the
    /// broker owns the client, only the broker's task can reach it.
    async fn register_client(&self, client: Client) -> Result<DeliveryQueue, ClientError> {
        let deliveries = client.deliveries().ok_or(ClientError::DeliveryBatch(
            DeliveryBatchError::ClientNotConnected(client.id()),
        ))?;
        if self.broker_handle.request(ConnectClient { client }).await? {
            Ok(deliveries)
        } else {
            Err(ClientError::ClientAlreadyConnected)
        }
    }

    async fn serve_until_expiration(
        &self,
        connection: &Arc<QuicClientConnection>,
        client_id: ClientId,
        admitted: AdmittedClient,
    ) -> Result<(), ClientError> {
        let AdmittedClient {
            requests,
            session,
            deliveries,
        } = admitted;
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
        let sending = self.deliver(connection, deliveries, deliveries_on_own_task);
        // Handling a request can wait on something that knows nothing of the
        // connection, such as the identity provider checking a refreshed
        // token. Those two branches therefore end with the connection.
        // Delivery already watches for it.
        let quic = connection.connection();
        let serving = async {
            let (received, sent, published) = tokio::join!(
                close_when_done(quic, while_open(quic, receiving)),
                close_when_done(quic, sending),
                close_when_done(quic, while_open(quic, publishing)),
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
            BrokerPorts::new(self.broker_handle.clone(), self.broker_handle.clone()),
            client_id,
            self.delivery_encoder.clone(),
        )
        .with_metrics(self.metrics.clone());
        let mut expiry = None;
        if let Some(session) = session {
            if let Some(limit) = self.player_publish_rate {
                handler = handler.with_publish_rate(limit);
            }
            expiry = Some(match &self.authentication {
                Some(gateway) => {
                    let (refresher, expiry) = SessionRefresher::new(
                        gateway.clone(),
                        Arc::new(self.broker_handle.clone()),
                        client_id,
                        session.identity,
                        session.expires,
                    );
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

/// What a client that passed admission is served with.
struct AdmittedClient {
    /// A player's request stream, already open because admission read the
    /// player's token from it. A service's is accepted while serving.
    requests: Option<IncomingRequests>,
    /// Players only: a service is trusted for as long as it stays connected.
    session: Option<PlayerSession>,
    /// Where the connection collects the messages routed to this client.
    deliveries: DeliveryQueue,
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
            _ = tokio::time::sleep_until(deadline) => {
                if *expiry.borrow() <= Instant::now() {
                    return;
                }
            },
            changed = expiry.changed() => {
                if changed.is_err() {
                    return tokio::time::sleep_until(deadline).await;
                }
            }
        }
    }
}

/// Runs `operation` for as long as the connection is open.
///
/// Once the connection is closed nothing the operation is waiting for can
/// reach the client any more, so it is dropped where it stands. Without
/// this a connection that has gone would keep its place in the broker, and
/// hold up shutdown, until that wait ended by itself.
///
/// The operation is polled first: when it ends because of the closure it
/// reports its own, more precise, error.
async fn while_open(
    connection: &quic::QuicConnection,
    operation: impl Future<Output = Result<(), ClientError>>,
) -> Result<(), ClientError> {
    tokio::select! {
        biased;
        result = operation => result,
        closed = connection.closed() => Err(closed.into()),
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

fn close_after_result<T>(connection: &quic::QuicConnection, result: &Result<T, ClientError>) {
    let reason = result
        .as_ref()
        .err()
        .map_or_else(|| "request stream ended".into(), ToString::to_string);
    if matches!(result, Err(ClientError::AuthenticationExpired)) {
        connection.close_with_details(CloseReason::AuthenticationExpired, reason.as_bytes());
    } else {
        connection.close_with_explanation(reason.as_bytes());
    }
}
