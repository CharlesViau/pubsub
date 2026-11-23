use super::BrokerHandle;
use crate::BrokerCommand;
use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::sync::oneshot;

#[derive(Debug, thiserror::Error)]
pub enum BrokerRequestError<AdmissionError> {
    #[error("broker command was not admitted")]
    NotAdmitted(#[source] AdmissionError),
    #[error("broker command outcome is unknown")]
    OutcomeUnknown,
}

impl BrokerHandle {
    pub async fn request<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<C::Output, BrokerRequestError<SendError<C>>> {
        let reply = self
            .send(command)
            .await
            .map_err(BrokerRequestError::NotAdmitted)?;
        await_reply(reply).await
    }

    /// Like [`Self::request`], on the queue reserved for delivery work.
    pub async fn request_delivery<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<C::Output, BrokerRequestError<SendError<C>>> {
        let reply = self
            .send_delivery(command)
            .await
            .map_err(BrokerRequestError::NotAdmitted)?;
        await_reply(reply).await
    }

    pub async fn try_request<C: BrokerCommand>(
        &self,
        command: C,
    ) -> Result<C::Output, BrokerRequestError<TrySendError<C>>> {
        let reply = self
            .try_send(command)
            .map_err(BrokerRequestError::NotAdmitted)?;
        await_reply(reply).await
    }
}

async fn await_reply<Output, AdmissionError>(
    reply: oneshot::Receiver<Output>,
) -> Result<Output, BrokerRequestError<AdmissionError>> {
    reply.await.map_err(|_| BrokerRequestError::OutcomeUnknown)
}
