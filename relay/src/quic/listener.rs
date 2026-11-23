use super::ClientError;
use super::acceptor::ClientAcceptor;
use super::server::close_endpoint;
use crate::metrics::count;
use broker::ClientId;
use communication::quic;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::{JoinError, JoinSet};

#[cfg(test)]
#[path = "../../tests/quic_support/admission.rs"]
mod tests;

pub(super) struct ClientListener {
    endpoint: quic::Endpoint,
    client_acceptor: ClientAcceptor,
    client_tasks: JoinSet<Result<(), ClientError>>,
    next_client_id: Option<u64>,
    max_connections: usize,
    /// Slots for connections that have not yet been admitted.
    pending_slots: Arc<Semaphore>,
}

impl ClientListener {
    pub(super) fn new(
        endpoint: quic::Endpoint,
        client_acceptor: ClientAcceptor,
        max_connections: usize,
    ) -> Self {
        let pending_connections = client_acceptor
            .max_pending_connections
            .map_or(max_connections, |limit| limit.get().min(max_connections));
        Self {
            endpoint,
            client_acceptor,
            client_tasks: JoinSet::new(),
            next_client_id: Some(1),
            max_connections,
            pending_slots: Arc::new(Semaphore::new(pending_connections)),
        }
    }

    pub(super) async fn run(mut self) -> Result<(), JoinError> {
        let accepting_result = self.accept_connections().await;
        close_endpoint(&self.endpoint);
        let clients_result = self.join_clients().await;
        accepting_result.and(clients_result)
    }

    async fn accept_connections(&mut self) -> Result<(), JoinError> {
        loop {
            tokio::select! {
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else { return Ok(()) };
                    self.admit_connection(incoming)?;
                }
                Some(result) = self.client_tasks.join_next(), if !self.client_tasks.is_empty() => {
                    let _ = result?;
                }
            }
        }
    }

    fn admit_connection(&mut self, incoming: quic::Incoming) -> Result<(), JoinError> {
        self.join_finished_clients()?;
        let Some(client_id) = self.next_client_id else {
            count(&self.client_acceptor.metrics.connections_refused);
            incoming.refuse();
            return Ok(());
        };
        if self.client_tasks.len() >= self.max_connections {
            count(&self.client_acceptor.metrics.connections_refused);
            tracing::debug!(
                limit = self.max_connections,
                "refused a connection at the connection limit"
            );
            incoming.refuse();
            return Ok(());
        }
        let Ok(pending) = self.pending_slots.clone().try_acquire_owned() else {
            count(&self.client_acceptor.metrics.connections_refused);
            tracing::debug!("refused a connection: too many are waiting to authenticate");
            incoming.refuse();
            return Ok(());
        };
        self.next_client_id = client_id.checked_add(1);
        self.client_tasks
            .spawn(self.client_acceptor.clone().serve_connection(
                incoming,
                ClientId(client_id),
                Some(pending),
            ));
        Ok(())
    }

    fn join_finished_clients(&mut self) -> Result<(), JoinError> {
        while let Some(result) = self.client_tasks.try_join_next() {
            let _ = result?;
        }
        Ok(())
    }

    async fn join_clients(&mut self) -> Result<(), JoinError> {
        let mut result = Ok(());
        while let Some(completed) = self.client_tasks.join_next().await {
            if let Err(error) = completed {
                result = Err(error);
            }
        }
        result
    }
}
