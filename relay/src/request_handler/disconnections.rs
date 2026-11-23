use crate::request_handler::HandleRequestError;
use broker::{ClientDisconnectionError, ClientDisconnectionResult, DisconnectionSubmissionError};
use communication::DisconnectRejection;

pub(super) fn response(
    result: Result<ClientDisconnectionResult, DisconnectionSubmissionError>,
) -> Result<Result<(), DisconnectRejection>, HandleRequestError> {
    match result {
        Ok(result) => Ok(result.map_err(rejection)),
        Err(DisconnectionSubmissionError::CommandQueueFull) => {
            Ok(Err(DisconnectRejection::BrokerBusy))
        }
        Err(error) => Err(error.into()),
    }
}

fn rejection(error: ClientDisconnectionError) -> DisconnectRejection {
    match error {
        ClientDisconnectionError::Unauthorized(_) | ClientDisconnectionError::NotAPlayer(_) => {
            DisconnectRejection::Unauthorized
        }
        ClientDisconnectionError::ClientNotConnected(_) => DisconnectRejection::ClientNotConnected,
    }
}
