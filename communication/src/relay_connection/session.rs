use crate::CloseError;
use crate::quic::{self, Endpoint, QuicConnection};
use std::time::Duration;

pub(super) struct Session {
    endpoint: Endpoint,
    pub(super) connection: QuicConnection,
    shutdown_timeout: Duration,
}

impl Session {
    pub(super) fn new(
        endpoint: Endpoint,
        connection: QuicConnection,
        shutdown_timeout: Duration,
    ) -> Self {
        Self {
            endpoint,
            connection,
            shutdown_timeout,
        }
    }

    pub(super) async fn close(&self) -> Result<(), CloseError> {
        self.close_endpoint();
        tokio::time::timeout(self.shutdown_timeout, self.endpoint.wait_idle())
            .await
            .map_err(|_| CloseError::TimedOut)
    }

    fn close_endpoint(&self) {
        quic::shut_down(&self.endpoint, b"client closed");
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.close_endpoint();
    }
}
