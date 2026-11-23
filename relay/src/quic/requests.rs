use super::{ClientError, RequestTimeouts};
use crate::request_handler::BrokerRequestHandler;
use broker::{BrokerHandle, PublicationRequester};
use communication::RequestProcessor;
use communication::quic::{IncomingRequests, QuicConnection};

pub(super) async fn handle_requests<P: PublicationRequester>(
    connection: &QuicConnection,
    handler: &RequestProcessor<BrokerRequestHandler<P, BrokerHandle>>,
    timeouts: RequestTimeouts,
    authenticated_stream: Option<IncomingRequests>,
) -> Result<(), ClientError> {
    let mut requests = match authenticated_stream {
        Some(requests) => requests,
        None => {
            connection
                .accept_control_requests(timeouts.frame_completion)
                .await?
        }
    };
    requests
        .serve(handler, timeouts.frame_completion)
        .await
        .map_err(ClientError::from)
}
