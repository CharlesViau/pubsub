use super::{ConnectionError, QuicConnection};
use crate::{RequestHandler, RequestProcessor};

#[derive(Debug, thiserror::Error)]
pub enum ServePublicationsError<HandlerError> {
    #[error("connection failed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("handling the publication failed: {0}")]
    Handler(HandlerError),
}

pub struct IncomingPublications {
    connection: QuicConnection,
}

impl IncomingPublications {
    pub(super) fn new(connection: QuicConnection) -> Self {
        Self { connection }
    }

    pub async fn serve<Handler: RequestHandler>(
        &mut self,
        processor: &RequestProcessor<Handler>,
    ) -> Result<(), ServePublicationsError<Handler::Error>> {
        loop {
            let datagram = self.connection.read_datagram().await?;
            processor
                .handle_unreliable_publication(&datagram)
                .await
                .map_err(ServePublicationsError::Handler)?;
        }
    }
}
