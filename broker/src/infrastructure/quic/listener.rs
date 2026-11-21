use super::SessionError;
use super::server::close_endpoint;
use super::session::SessionContext;
use crate::domain::client::ClientId;
use tokio::task::{JoinError, JoinSet};
use transport::quic;

pub(super) struct SessionListener {
    endpoint: quic::Endpoint,
    context: SessionContext,
    sessions: JoinSet<Result<(), SessionError>>,
    next_client_id: Option<u64>,
    max_connections: usize,
}

impl SessionListener {
    pub(super) fn new(
        endpoint: quic::Endpoint,
        context: SessionContext,
        max_connections: usize,
    ) -> Self {
        Self {
            endpoint,
            context,
            sessions: JoinSet::new(),
            next_client_id: Some(1),
            max_connections,
        }
    }

    pub(super) async fn run(mut self) -> Result<(), JoinError> {
        let accepting_result = self.accept_connections().await;
        close_endpoint(&self.endpoint);
        let sessions_result = self.finish_sessions().await;
        accepting_result.and(sessions_result)
    }

    async fn accept_connections(&mut self) -> Result<(), JoinError> {
        loop {
            tokio::select! {
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else { return Ok(()) };
                    self.admit_connection(incoming);
                }
                Some(result) = self.sessions.join_next(), if !self.sessions.is_empty() => {
                    let _ = result?;
                }
            }
        }
    }

    fn admit_connection(&mut self, incoming: quic::Incoming) {
        let Some(client_id) = self.next_client_id else {
            incoming.refuse();
            return;
        };
        if self.sessions.len() >= self.max_connections {
            incoming.refuse();
            return;
        }
        self.next_client_id = client_id.checked_add(1);
        self.sessions
            .spawn(self.context.clone().run(incoming, ClientId(client_id)));
    }

    async fn finish_sessions(&mut self) -> Result<(), JoinError> {
        let mut result = Ok(());
        while let Some(completed) = self.sessions.join_next().await {
            if let Err(error) = completed {
                result = Err(error);
            }
        }
        result
    }
}
